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

// Offline ggml CUDA GatedDeltaNet benchmark for check_cuda_delta.py.
// Copy inputs and results only during setup and correctness checks.
#include <ggml-alloc.h>
#include <ggml-cuda.h>

struct Graph {
    ggml_backend_t backend;
    ggml_context *ctx;
    ggml_cgraph *graph;
    ggml_backend_buffer_t buffer;
    ggml_tensor *result;

    ~Graph() {
        if (buffer)
            ggml_backend_buffer_free(buffer);
        if (ctx)
            ggml_free(ctx);
        if (backend)
            ggml_backend_free(backend);
    }
};

extern "C" Graph *prepare(int device, int n, int kh, int vh, const float **inputs) {
    auto *p = new Graph{};
    p->backend = ggml_backend_cuda_init(device);
    p->ctx = ggml_init({1024 * 1024, nullptr, true});
    if (!p->backend || !p->ctx) {
        delete p;
        return nullptr;
    }
    p->graph = ggml_new_graph_custom(p->ctx, 16, false);
    auto tensor = [&](int width, int heads) {
        return ggml_new_tensor_4d(p->ctx, GGML_TYPE_F32, width, heads, n, 1);
    };
    ggml_tensor *args[] = {tensor(128, kh), tensor(128, kh),
                           tensor(128, vh), tensor(1, vh),
                           tensor(1, vh),   ggml_new_tensor_4d(p->ctx, GGML_TYPE_F32, 128, 128, vh, 1)};
    p->result = ggml_gated_delta_net_ext(p->ctx, args[0], args[1], args[2], args[3], args[4], args[5], nullptr,
                                         nullptr, nullptr, nullptr, false);
    ggml_build_forward_expand(p->graph, p->result);
    p->buffer = ggml_backend_alloc_ctx_tensors(p->ctx, p->backend);
    if (!p->buffer || !ggml_backend_supports_op(p->backend, p->result)) {
        delete p;
        return nullptr;
    }
    for (int i = 0; i < 6; ++i) ggml_backend_tensor_set(args[i], inputs[i], 0, ggml_nbytes(args[i]));
    return p;
}

extern "C" bool launch_graph(Graph *p) {
    return ggml_backend_graph_compute_async(p->backend, p->graph) == GGML_STATUS_SUCCESS;
}

extern "C" void read_result(Graph *p, float *dest) {
    ggml_backend_synchronize(p->backend);
    ggml_backend_tensor_get(p->result, dest, 0, ggml_nbytes(p->result));
}

extern "C" void release_graph(Graph *p) {
    ggml_backend_synchronize(p->backend);
    delete p;
}
