# Antfly inference

Antfly's local inference engine provides embeddings, reranking, classification,
extraction, generation, transcription, and model management. All first-party
Antfly code is Apache-2.0.

Use the public `antfly` CLI:

```sh
antfly inference pull <model>
antfly inference list
antfly inference chat <model>
antfly inference run
antfly inference --help
```

`libantfly` exposes the same runtime in-process through the C API and embedded
language bindings. Neither the library nor its packages require a CLI executable.
See the [repository README](../../../README.md) and [C API](../../CAPI.md).

From `zig/`, build the public CLI with `zig build antfly`, the embedding library
with `zig build libantfly`, or both with `zig build release`.

Plain `zig build` automatically performs [local cache cleanup](../../README.md#reusing-local-build-outputs) before the next compilation. For memory-bounded builds and immediate cleanup after success, run
`python3 ../../tools/run_bounded_zig_build.py -- build` inside this directory.
This runs the same standalone graph as `zig build` and
builds `zig-out/bin/antfly-inference-dev`. It accepts direct commands such as
`antfly-inference-dev run`; benchmark and qualification scripts use it to avoid
building server adapters. It is a development tool and is not shipped in native
release archives or language packages. Browser inference retains its independent
WASM build targets.

## Generate with multiple Macs

Gemma 4 26B-A4B QAT Q4_0 can split its 30 decoder layers across Metal workers.
Install the same Metal-enabled `antfly` on each Mac and make the same GGUF
available on each. The coordinator uses Python 3 and SSH with previously trusted
host keys and noninteractive authentication. Run this example on the first Mac:

```sh
antfly inference generate /models/gemma-4-26B_q4_0-it.gguf 'Say hello in Japanese.' \
  --a4b-worker local /usr/local/bin/antfly - 15 \
  --a4b-worker stinkbug /usr/local/bin/antfly /data/gemma-4-26B_q4_0-it.gguf 30 \
  --max-tokens 32 --disable-thinking
```

Each worker takes a host, executable path, GGUF path, and exclusive end layer.
The example assigns layers 0–14 to the caller and 15–29 to Stinkbug. A GGUF
path of `-` uses the positional model path on that worker. To relay from a
remote worker, use SSH host names for every worker and pass the relay's zero-based
index with `--coordinator-worker`. That Mac also needs Python 3 and SSH access
to the other workers.

For an image or video prompt, put the vision projector alongside the decoder on
each worker. Pass `--image /path/to/invoice.png` or `--video /path/to/clip.mp4`
with the user prompt. The media path must resolve to identical bytes on each
worker. Each worker can use its own decoder directory.

The command writes generated text to stdout when the sequence finishes. Greedy
generation stops at EOS or the output limit. Pass `--ignore-eos` for fixed-length
qualification. Use `--print-token-ids` for IDs on stderr or `--a4b-out-dir DIR`
to retain stage logs and placement measurements.

## CUDA deployment

Canonical artifacts are generated with CUDA 13.2.86. Precompiled native images
require a driver exposing CUDA Driver API 13.0 or newer (normally NVIDIA R580+);
installing the CUDA toolkit on the deployment host is unnecessary. L4 uses the
bundled SM89 image and A100 uses SM80.

The portable profile, and fatbin fallback on a future GPU without a bundled
native image, require CUDA Driver API 13.2 or newer to JIT the bundled PTX 9.2.
Use a driver compatible with CUDA 13.2 (normally R595+) for those paths. The
standalone SM89 profile admits only compatible SM89 devices. Canonical profiles
require compute capability 7.5 or newer.

Context initialization checks the selected profile, device and driver capability
before retaining a context or allocating device storage. An old driver reports
`CudaDriverTooOld` with the required version and upgrade guidance; an incompatible
standalone image reports `CudaArtifactUnsupportedDevice`. The fast-compressed
fatbin retains all supported native targets and fallback PTX. Its compression
format floor of CUDA 12.4 is distinct from this deployment contract.
