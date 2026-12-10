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

// Test-only llama.cpp media replay. The benchmark verifies the independently
// expanded prompt, the returned token stream, and this binary receipt.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

static int32_t history[512];
static size_t count, cursor;
static FILE *receipt;
static _Thread_local bool replaying_output;
static int32_t (*original)(void *, void *, int32_t, bool);
static const char symbol[] = "_Z21common_sampler_sampleP14common_samplerP13llama_contextib";

static void start(void) {
    const char *input = getenv("A4B_PINNED_REPLAY_IDS");
    const char *output = getenv("A4B_PINNED_IDS_RECEIPT");
    if (!input || !output) abort();
    FILE *source = fopen(input,"rb");
    if (!source) { perror("open replay history"); abort(); }
    count = fread(history,sizeof(history[0]),sizeof(history)/sizeof(history[0]),source);
    if (count == 0 || ferror(source) || fgetc(source) != EOF || ftell(source) != (long)(count*sizeof(history[0]))) abort();
    fclose(source);
    receipt = fopen(output,"wb");
    if (!receipt) { perror("open replay receipt"); abort(); }
    original = dlsym(RTLD_NEXT,symbol);
    if (!original) { fprintf(stderr,"%s\n",dlerror()); abort(); }
}

int32_t media_sample(void *sampler,void *context,int32_t row,bool grammar_first) __asm__("_Z21common_sampler_sampleP14common_samplerP13llama_contextib");
int32_t media_sample(void *sampler,void *context,int32_t row,bool grammar_first) {
    if (!original) start();
    if (cursor >= count) abort();
    replaying_output = false;
    (void)original(sampler,context,row,grammar_first);
    const int32_t token = history[cursor++];
    replaying_output = true;
    if (fwrite(&token,sizeof(token),1,receipt)!=1) abort();
    return token;
}

bool llama_vocab_is_eog(const void *vocab,int32_t token) {
    static bool (*is_eog)(const void *,int32_t);
    if (replaying_output && cursor && token == history[cursor-1]) return false;
    if (!is_eog) is_eog = dlsym(RTLD_NEXT,"llama_vocab_is_eog");
    if (!is_eog) abort();
    return is_eog(vocab,token);
}

__attribute__((destructor)) static void finish(void) {
    if (receipt) {
        const int status = fclose(receipt);
        if (cursor!=count || status!=0) {
            fprintf(stderr,"media replay stopped after %zu/%zu IDs\n",cursor,count);
            abort();
        }
    }
}
