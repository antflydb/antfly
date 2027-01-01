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

#pragma once

#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <CommonCrypto/CommonDigest.h>
#include <dispatch/dispatch.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// Precompiled Metal libraries. scripts/regen-metal-artifacts.sh compiles each
// runtime library input offline into metal_artifacts/. A cold source compile
// of the shared shader library takes seconds; loading its metallib does not.
//
// An artifact is selected only by the SHA-256 of its complete compile input:
// source text, language version, math policy and preprocessor macros. Kernel
// edits, environment overrides and unset (OS-dependent) language versions
// therefore miss and compile from source, as before.
//
// Artifacts are stored LZFSE-compressed, favoring load speed over the smallest
// file like the CUDA fatbin's fast compression; the shared shader metallib
// shrinks about fourfold and decompresses in milliseconds.
typedef struct {
    const char *name;
    uint8_t input_digest[CC_SHA256_DIGEST_LENGTH];
    const unsigned char *bytes;
    size_t length;
    size_t metallib_length;
    uint8_t payload_digest[CC_SHA256_DIGEST_LENGTH];
} antfly_metal_precompiled_library;

#if defined(ANTFLY_METAL_ARTIFACT_HEADER)
#include ANTFLY_METAL_ARTIFACT_HEADER
#elif defined(__has_embed) && __has_include("metal_artifacts/metal_artifacts.h") && !defined(ANTFLY_METAL_GENERATING_ARTIFACTS)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wc23-extensions"
#include "metal_artifacts/metal_artifacts.h"
#pragma clang diagnostic pop
#else
static const antfly_metal_precompiled_library antfly_metal_precompiled_libraries[1] = {{0}};
static const size_t antfly_metal_precompiled_library_count = 0;
#endif

static void antfly_metal_library_input_digest(NSString *source, MTLCompileOptions *options, NSUInteger language, uint8_t digest[CC_SHA256_DIGEST_LENGTH]) {
    NSMutableString *header = [NSMutableString stringWithFormat:
        @"antfly-metal-library-input-v1\nlanguage=%lu\nmath=%ld\nfunctions=%ld\n",
        (unsigned long)language, (long)options.mathMode, (long)options.mathFloatingPointFunctions];
    NSDictionary<NSString *, NSObject *> *macros = options.preprocessorMacros;
    for (NSString *key in [macros.allKeys sortedArrayUsingSelector:@selector(compare:)]) {
        [header appendFormat:@"macro %@=%@\n", key, macros[key]];
    }
    [header appendString:@"source\n"];
    NSMutableData *input = [[header dataUsingEncoding:NSUTF8StringEncoding] mutableCopy];
    [input appendData:[source dataUsingEncoding:NSUTF8StringEncoding]];
    CC_SHA256(input.bytes, (CC_LONG)input.length, digest);
}

static BOOL antfly_metal_precompiled_env_enabled(const char *name, BOOL fallback) {
    const char *value = getenv(name);
    if (value == NULL || value[0] == '\0') return fallback;
    return !(strcmp(value, "0") == 0 || strcasecmp(value, "false") == 0 || strcasecmp(value, "off") == 0);
}

// The decompressed metallib, or nil when the artifact is corrupt.
static NSData *antfly_metal_precompiled_metallib(const antfly_metal_precompiled_library *entry) {
    uint8_t digest[CC_SHA256_DIGEST_LENGTH];
    CC_SHA256(entry->bytes, (CC_LONG)entry->length, digest);
    if (memcmp(digest, entry->payload_digest, sizeof(digest)) != 0) return nil;
    NSData *compressed = [NSData dataWithBytesNoCopy:(void *)entry->bytes length:entry->length freeWhenDone:NO];
    NSData *metallib = [compressed decompressedDataUsingAlgorithm:NSDataCompressionAlgorithmLZFSE error:NULL];
    return metallib.length == entry->metallib_length ? metallib : nil;
}

static const antfly_metal_precompiled_library *antfly_metal_find_precompiled_library(NSString *source, MTLCompileOptions *options) {
    if (antfly_metal_precompiled_library_count == 0 || source == nil || options == nil) return NULL;
    uint8_t digest[CC_SHA256_DIGEST_LENGTH];
    antfly_metal_library_input_digest(source, options, options.languageVersion, digest);
    for (size_t i = 0; i < antfly_metal_precompiled_library_count; ++i) {
        const antfly_metal_precompiled_library *entry = &antfly_metal_precompiled_libraries[i];
        if (memcmp(entry->input_digest, digest, sizeof(digest)) == 0) return entry;
    }
    return NULL;
}

// Drop-in for newLibraryWithSource:options:error:. Set
// ANTFLY_INFERENCE_METAL_PRECOMPILED=0 to always compile from source and
// ANTFLY_INFERENCE_METAL_PRECOMPILED_TRACE=1 to log each selection.
static id<MTLLibrary> antfly_metal_new_library(id<MTLDevice> device, NSString *source, MTLCompileOptions *options, NSError **error) {
    const BOOL trace = antfly_metal_precompiled_env_enabled("ANTFLY_INFERENCE_METAL_PRECOMPILED_TRACE", NO);
    if (antfly_metal_precompiled_env_enabled("ANTFLY_INFERENCE_METAL_PRECOMPILED", YES)) {
        const antfly_metal_precompiled_library *entry = antfly_metal_find_precompiled_library(source, options);
        if (entry != NULL) {
            NSData *metallib = antfly_metal_precompiled_metallib(entry);
            NSError *load_error = nil;
            id<MTLLibrary> library = nil;
            if (metallib != nil) {
                // The block retains the decompressed bytes until Metal releases the data.
                dispatch_data_t data = dispatch_data_create(metallib.bytes, metallib.length, NULL, ^{ (void)metallib; });
                library = [device newLibraryWithData:data error:&load_error];
            }
            if (library != nil) {
                if (trace) fprintf(stderr, "metal-precompiled hit name=%s\n", entry->name);
                return library;
            }
            // An OS older than the artifact's language version rejects it.
            fprintf(stderr, "metal-precompiled load failed name=%s error=%s; compiling source\n", entry->name,
                load_error.localizedDescription.UTF8String ?: "unknown");
        } else if (trace) {
            fprintf(stderr, "metal-precompiled miss bytes=%lu\n", (unsigned long)source.length);
        }
    } else if (trace) {
        fprintf(stderr, "metal-precompiled disabled\n");
    }
    return [device newLibraryWithSource:source options:options error:error];
}

// The offline compiler flags equivalent to an MTLCompileOptions request.
// Returns nil for options without an offline equivalent.
__attribute__((unused))
static NSArray<NSString *> *antfly_metal_offline_compiler_flags(MTLCompileOptions *options) {
    NSMutableArray<NSString *> *flags = [NSMutableArray array];
    switch ((NSUInteger)options.languageVersion) {
    case MTLLanguageVersion3_1: [flags addObjectsFromArray:@[@"-std=metal3.1", @"-mmacosx-version-min=14.0"]]; break;
    case MTLLanguageVersion3_2: [flags addObjectsFromArray:@[@"-std=metal3.2", @"-mmacosx-version-min=15.0"]]; break;
    case 0x40000u: [flags addObjectsFromArray:@[@"-std=metal4.0", @"-mmacosx-version-min=26.0"]]; break;
    default: return nil;
    }
    switch (options.mathMode) {
    case MTLMathModeFast: [flags addObject:@"-fmetal-math-mode=fast"]; break;
    case MTLMathModeRelaxed: [flags addObject:@"-fmetal-math-mode=relaxed"]; break;
    case MTLMathModeSafe: [flags addObject:@"-fmetal-math-mode=safe"]; break;
    default: return nil;
    }
    switch (options.mathFloatingPointFunctions) {
    case MTLMathFloatingPointFunctionsFast: [flags addObject:@"-fmetal-math-fp32-functions=fast"]; break;
    case MTLMathFloatingPointFunctionsPrecise: [flags addObject:@"-fmetal-math-fp32-functions=precise"]; break;
    default: return nil;
    }
    NSDictionary<NSString *, NSObject *> *macros = options.preprocessorMacros;
    // The device compiler targets the OS it runs on. A library whose headers
    // change behavior above the language's first OS names the target it needs.
    const long target = [[macros[@"ANTFLY_METAL_DEPLOYMENT_TARGET"] description] integerValue];
    if (target > 0) flags[1] = [NSString stringWithFormat:@"-mmacosx-version-min=%ld.%ld", target / 10000, target / 100 % 100];
    for (NSString *key in [macros.allKeys sortedArrayUsingSelector:@selector(compare:)]) {
        [flags addObject:[NSString stringWithFormat:@"-D%@=%@", key, macros[key]]];
    }
    return flags;
}
