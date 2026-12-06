// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//
// Project a PNG or sampled MP4 through the pinned fork's mtmd. Writes only
// final, unscaled vision activations, in frame order. The decoder qualification
// inserts these rows into the independently checked expanded prompt.
#include "llama.h"
#include "mtmd.h"
#include "mtmd-helper.h"

#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <memory>
#include <stdexcept>

static size_t project(mtmd_context *ctx, const mtmd_bitmap *bitmap,
                      size_t width, std::ofstream &output) {
    const char *marker = mtmd_default_marker();
    const mtmd_input_text text{marker, std::strlen(marker), false, true};
    std::unique_ptr<mtmd_input_chunks, decltype(&mtmd_input_chunks_free)> chunks(
        mtmd_input_chunks_init(), mtmd_input_chunks_free);
    if (!chunks || mtmd_tokenize(ctx, chunks.get(), &text, &bitmap, 1) != 0)
        throw std::runtime_error("media preprocessing failed");
    size_t rows = 0;
    for (size_t i = 0; i < mtmd_input_chunks_size(chunks.get()); ++i) {
        const auto *chunk = mtmd_input_chunks_get(chunks.get(), i);
        if (mtmd_input_chunk_get_type(chunk) != MTMD_INPUT_CHUNK_TYPE_IMAGE) continue;
        if (mtmd_encode_chunk(ctx, chunk) != 0)
            throw std::runtime_error("vision encoder failed");
        const float *values = mtmd_get_output_embd(ctx);
        const size_t n = mtmd_input_chunk_get_n_tokens(chunk);
        if (!values || !n || n > std::numeric_limits<size_t>::max() / width / sizeof(float))
            throw std::runtime_error("invalid vision output shape");
        for (size_t j = 0; j < n * width; ++j)
            if (!std::isfinite(values[j])) throw std::runtime_error("nonfinite vision activation");
        output.write(reinterpret_cast<const char *>(values), n * width * sizeof(float));
        rows += n;
    }
    if (!rows) throw std::runtime_error("no image tokens");
    return rows;
}

int main(int argc, char **argv) try {
    if (argc != 7) {
        std::fprintf(stderr, "usage: %s MODEL MMPROJ MEDIA FPS TOKENS_PER_FRAME OUTPUT.f32\n", argv[0]);
        return 2;
    }
    llama_backend_init();
    auto params = llama_model_default_params();
    // mtmd validates the decoder input width. Vocabulary-only loading skips
    // the diffusion architecture metadata needed by llama_model_n_embd_inp.
    params.n_gpu_layers = 0;
    std::unique_ptr<llama_model, decltype(&llama_model_free)> model(
        llama_model_load_from_file(argv[1], params), llama_model_free);
    if (!model || llama_model_n_embd_inp(model.get()) != 2816)
        throw std::runtime_error("unexpected decoder geometry");
    auto config = mtmd_context_params_default();
    config.use_gpu = true;
    config.image_min_tokens = config.image_max_tokens = std::stoi(argv[5]);
    auto opt = mtmd_helper_init_opt_default();
    opt.video_params.fps_target = std::stof(argv[4]);
    opt.video_params.no_soundtrack = true;
    opt.video_params.timestamp_interval_ms = 0;
    if (!(opt.video_params.fps_target > 0) || config.image_max_tokens <= 0)
        throw std::runtime_error("positive FPS and token budget required");
    mtmd::context_ptr ctx(mtmd_init_from_file(argv[2], model.get(), config));
    if (!ctx) throw std::runtime_error("projector initialization failed");
    auto raw = mtmd_helper_bitmap_init_from_file(ctx.get(), argv[3], false, opt);
    mtmd::bitmap_ptr image(raw.bitmap);
    std::unique_ptr<mtmd_helper_video, decltype(&mtmd_helper_video_free)> video(
        raw.video_ctx, mtmd_helper_video_free);
    std::ofstream output(argv[6], std::ios::binary);
    output.exceptions(std::ios::failbit | std::ios::badbit);
    size_t frames = 0, rows = 0;
    if (video) {
        while (true) {
            mtmd_bitmap *bitmap = nullptr;
            char *text = nullptr;
            const int rc = mtmd_helper_video_read_next(video.get(), &bitmap, &text);
            mtmd::bitmap_ptr frame(bitmap);
            std::free(text);
            if (rc == -1) break;
            if (rc != 0) throw std::runtime_error("video decode failed");
            if (!frame) continue;
            rows += project(ctx.get(), frame.get(), 2816, output);
            ++frames;
        }
    } else if (image) {
        rows = project(ctx.get(), image.get(), 2816, output);
        frames = 1;
    }
    if (!frames) throw std::runtime_error("no frames decoded");
    output.close();
    std::printf("frames=%zu rows=%zu width=2816\n", frames, rows);
    return 0;
} catch (const std::exception &e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
}
