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

#define _GNU_SOURCE
#include <cuda.h>
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static __typeof__(&cuModuleGetFunction) real_lookup;
static __typeof__(&cuLaunchKernel) real_launch;
static CUmodule modules[2];
static CUfunction original[2], candidate[2];
static unsigned int substituted[2];

static CUresult lookup(CUfunction *function, CUmodule module, const char *name) {
    CUresult result = real_lookup(function, module, name);
    const char *directory = getenv("ANTFLY_QUALIFICATION_OVERLAP_DIR");
    if (result != CUDA_SUCCESS || !directory) return result;
    for (unsigned int i = 0; i < 2; ++i) {
        unsigned int width = i ? 512 : 256;
        char symbol[128];
        snprintf(symbol, sizeof(symbol),
                 "antfly_gqa_attention_decode_turboquant_score_prework_serial_hd%u_f32_v1", width);
        if (strcmp(symbol, name)) continue;
        original[i] = *function;
        if (modules[i]) continue;
        char *path = NULL;
        if (asprintf(&path, "%s/overlap-%u.cubin", directory, width) < 0) abort();
        void *driver = dlopen("libcuda.so.1", RTLD_NOW);
        __typeof__(&cuModuleLoad) load = dlsym(driver, "cuModuleLoad");
        if (!load || load(&modules[i], path) || real_lookup(&candidate[i], modules[i], symbol))
            abort();
        free(path);
    }
    return result;
}

static CUresult launch(CUfunction function, unsigned int x, unsigned int y, unsigned int z,
                       unsigned int bx, unsigned int by, unsigned int bz, unsigned int shared,
                       CUstream stream, void **params, void **extra) {
    for (unsigned int i = 0; i < 2; ++i) {
        if (candidate[i] && function == original[i] && shared && x == 16 && y == 1 &&
            z == 1 && bx == (i ? 512u : 256u) && by == 1 && bz == 1) {
            function = candidate[i];
            bx += 32;
            ++substituted[i];
            break;
        }
    }
    return real_launch(function, x, y, z, bx, by, bz, shared, stream, params, extra);
}

void *dlsym(void *handle, const char *name) {
    void *(*next)(void *, const char *) = dlvsym(RTLD_NEXT, "dlsym", "GLIBC_2.17");
    void *symbol = next(handle, name);
    if (!strcmp(name, "cuModuleGetFunction")) {
        real_lookup = symbol;
        return lookup;
    }
    if (!strcmp(name, "cuLaunchKernel")) {
        real_launch = symbol;
        return launch;
    }
    return symbol;
}

__attribute__((destructor)) static void report(void) {
    fprintf(stderr, "qualification concurrent denominator CUDA HD256=%u HD512=%u\n",
            substituted[0], substituted[1]);
}
