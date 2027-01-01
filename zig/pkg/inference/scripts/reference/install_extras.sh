#!/bin/bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# What the Decider, Inkling 2 and DiffusionGemma references need beyond
# llama.cpp, PyTorch and vLLM under ~/ref. On the CUDA host those are
# llama.cpp v1.2.0 built with -DGGML_CUDA=ON into ~/ref/llama.cpp-build and
# `uv pip install vllm` into the venv ~/ref/torch; on a Mac `llama-metal`
# builds the same llama.cpp release for Metal. Everything lands under ~/ref
# and the shared model store; no sudo. Each step is skipped when its output
# exists.
#
#   install_extras.sh headers|fla|decider|inkling|all       # CUDA host
#   install_extras.sh whispercpp-cuda|whisper-models|gliner2 # CUDA host, cuda_sweep
#   install_extras.sh llama-metal|inkling                   # Mac
#
# llama-metal  llama.cpp v1.2.0 (commit 7b923e60af99, the CUDA host's
#          revision) with Metal into ~/ref/llama.cpp-build: llama-server
#          only. Run it under the host's lock.
# headers  Python development headers for vLLM's Triton, which compiles a C
#          extension at start (`Python.h: No such file or directory` without
#          them). Export VLLM_CPATH as printed for server.sh.
# fla      flash-linear-attention 0.5.2 and fla-core for the publisher's
#          Decider fast path, in their own directory (not in the vLLM venv).
# decider  Decider Flash v1.2 at the pinned revision into the model store,
#          its BF16 GGUF with llama.cpp's converter, and the llama.cpp
#          benchmark of ../decider/bench_decider_llama.cpp. Read the snapshot's
#          source/ before running it: decider_reference.sh imports it.
# inkling  The NVFP4 GGUF of Inkling 2 Mini for llama.cpp (17.6 GB).
# whispercpp-cuda  whisper.cpp v1.9.6 (the Macs' release) with CUDA for the
#          host's compute capability into ~/ref/whisper.cpp-build:
#          whisper-server and whisper-cli. CUDA_HOME picks the toolkit
#          (default /usr/local/cuda-13.2), CUDA_ARCH the architecture
#          (default 121, the GB10).
# whisper-models  The float16 ggml files of tiny, small, large-v3-turbo and
#          large-v3 for whisper.cpp, each in its own directory under
#          ~/ref/models/whisper-ggml, and the Hugging Face checkpoints of the
#          same sizes in the model store (only the missing ones).
# gliner2  The publisher's gliner2 2.1.0 package and peft, the GLiNER2.5
#          reference, into ~/ref/gliner2-pkg without dependencies (the vLLM
#          venv already has torch and transformers). Reference scripts add it
#          to sys.path because they run with -I.
#
# Downloads use an anonymous client. WORK (default ./decider-reference)
# receives bench-llama.
set -u
R=$HOME/ref
PY=$R/torch/bin/python
HF=$R/torch/bin/hf
[ -x "$HF" ] || HF=$R/torch/.venv/bin/hf
here=$(cd "$(dirname "$0")" && pwd)
store=$HOME/.antfly/inference/models
export HF_HUB_DISABLE_TELEMETRY=1 DO_NOT_TRACK=1 HF_HOME=$R/hf-home UV_CACHE_DIR=$R/uv-cache
headers() {
  d=$R/python-dev
  if [ ! -f "$d/usr/include/python3.12/Python.h" ]; then
    mkdir -p "$d/deb" && (cd "$d/deb" && apt-get download libpython3.12-dev && for f in *.deb; do dpkg -x "$f" "$d"; done)
  fi
  echo "export VLLM_CPATH=$d/usr/include/python3.12:$d/usr/include"
}
fla() {
  [ -d "$R/decider-fla/fla/ops" ] || uv pip install --python "$PY" --target "$R/decider-fla" --no-deps \
    flash-linear-attention==0.5.2 fla-core==0.5.2 einops
}
decider() {
  c=$store/perplexity-ai/pplx-decider-flash-v1.2
  [ -f "$c/readout.safetensors" ] || "$HF" download perplexity-ai/pplx-decider-flash-v1.2 \
    --revision 281b36bf3a1107754a1c9ad5ae30851ac83579c3 --local-dir "$c"
  g=$R/models/pplx-decider-flash-v1.2-gguf/decider-flash-v1.2-bf16.gguf
  mkdir -p "$(dirname "$g")"
  # The converter imports its own package from its directory, so no -I here;
  # it reads safetensors and JSON only.
  [ -f "$g" ] || (cd "$(dirname "$g")" && "$PY" -s -E "$R/llama.cpp/convert_hf_to_gguf.py" "$c" --outtype bf16 --outfile "$g")
  W=${WORK:-$PWD/decider-reference}; mkdir -p "$W"
  L=$R/llama.cpp-build/bin
  [ -x "$W/bench-llama" ] || g++ -O3 -std=c++17 -I"$R/llama.cpp/include" -I"$R/llama.cpp/ggml/include" -I"$R/llama.cpp/vendor" \
    "$here/../decider/bench_decider_llama.cpp" -L"$L" -Wl,-rpath,"$L" -lllama -o "$W/bench-llama"
  echo "export GGUF=$g"
}
inkling() {
  d=$R/models/Inkling-2-Mini-GGUF
  [ -f "$d/Inkling-2-Mini-NVFP4.gguf" ] || "$HF" download ggml-org/Inkling-2-Mini-GGUF Inkling-2-Mini-NVFP4.gguf README.md --local-dir "$d"
  echo "export GGUF=$d/Inkling-2-Mini-NVFP4.gguf"
}
llama_metal() {
  s=$R/llama.cpp
  [ -d "$s/.git" ] || git clone --branch v1.2.0 --depth 1 https://github.com/ggml-org/llama.cpp "$s"
  [ "$(git -C "$s" rev-parse HEAD)" = 7b923e60af99239b876f33c192b736623ab573cf ] || { echo "unexpected llama.cpp revision" >&2; return 1; }
  cmake=$(command -v cmake || echo "$R/bin/cmake")
  [ -x "$R/llama.cpp-build/bin/llama-server" ] || {
    "$cmake" -S "$s" -B "$R/llama.cpp-build" -DCMAKE_BUILD_TYPE=Release -DGGML_METAL=ON -DLLAMA_CURL=OFF \
      -DLLAMA_OPENSSL=OFF -DLLAMA_BUILD_TESTS=OFF -DLLAMA_BUILD_EXAMPLES=OFF &&
    "$cmake" --build "$R/llama.cpp-build" --target llama-server -j "$(sysctl -n hw.ncpu)"
  }
  echo "export LLAMA_BIN=$R/llama.cpp-build/bin"
}
whispercpp_cuda() {
  s=$R/whisper.cpp
  [ -d "$s/.git" ] || git clone --branch v1.9.6 --depth 1 https://github.com/ggml-org/whisper.cpp "$s"
  echo "whisper.cpp $(git -C "$s" rev-parse HEAD)"
  cuda=${CUDA_HOME:-/usr/local/cuda-13.2}
  [ -x "$R/whisper.cpp-build/bin/whisper-server" ] || {
    cmake -S "$s" -B "$R/whisper.cpp-build" -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON \
      -DCMAKE_CUDA_COMPILER="$cuda/bin/nvcc" -DCMAKE_CUDA_ARCHITECTURES="${CUDA_ARCH:-121}" \
      -DWHISPER_BUILD_TESTS=OFF -DWHISPER_SDL2=OFF &&
    cmake --build "$R/whisper.cpp-build" --target whisper-server whisper-cli -j 8
  }
  echo "export WHISPERCPP_BIN=$R/whisper.cpp-build/bin"
}
whisper_models() {
  for size in tiny small large-v3-turbo large-v3; do
    d=$R/models/whisper-ggml/$size
    mkdir -p "$d"
    [ -f "$d/ggml-$size.bin" ] || "$HF" download ggerganov/whisper.cpp "ggml-$size.bin" --local-dir "$d"
    c=$store/openai/whisper-$size
    if [ ! -d "$c" ] && ! compgen -G "$c--antfly-*" >/dev/null; then
      "$HF" download "openai/whisper-$size" --local-dir "$c" \
        --include '*.json' --include '*.txt' --include model.safetensors
    fi
  done
}
gliner2() {
  [ -d "$R/gliner2-pkg/gliner2" ] || uv pip install --python "$PY" --target "$R/gliner2-pkg" --no-deps gliner2==2.1.0 peft==0.17.1
  echo "export GLINER2_PATH=$R/gliner2-pkg"
}
case ${1:?step} in
  headers|fla|decider|inkling|gliner2) "$1";;
  whispercpp-cuda) whispercpp_cuda;;
  whisper-models) whisper_models;;
  llama-metal) llama_metal;;
  all) headers; fla; decider; inkling;;
  *) echo "unknown step $1" >&2; exit 2;;
esac
