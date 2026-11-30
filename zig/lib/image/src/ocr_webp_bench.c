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

// SPDX-License-Identifier: Apache-2.0
#include <stdint.h>
#include <webp/encode.h>

size_t benchEncodeExactWebp(const uint8_t *rgba, uint32_t width, uint32_t height) {
    WebPConfig config;
    WebPPicture picture;
    if (!WebPConfigInit(&config) || !WebPPictureInit(&picture)) return 0;
    config.lossless = 1;
    config.exact = 1;
    config.method = 4;
    picture.use_argb = 1;
    picture.width = (int)width;
    picture.height = (int)height;
    WebPMemoryWriter output;
    WebPMemoryWriterInit(&output);
    picture.writer = WebPMemoryWrite;
    picture.custom_ptr = &output;
    size_t size = 0;
    if (WebPPictureImportRGBA(&picture, rgba, (int)width * 4) &&
        WebPEncode(&config, &picture)) size = output.size;
    WebPMemoryWriterClear(&output);
    WebPPictureFree(&picture);
    return size;
}
