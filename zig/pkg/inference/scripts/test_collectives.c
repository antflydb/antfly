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

// Linux test double for exactly two CUDA processes sharing one GPU.
// Synchronous host staging exercises the actual trainer ABI and rank order.
// Never install this library or use it for NCCL performance measurements.
#include <cuda_runtime_api.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/random.h>
#include <sys/un.h>
#include <unistd.h>

typedef struct { unsigned char bytes[128]; } Id;
static int fd, rank, grouped;

int ncclGetUniqueId(Id *id) {
    return getrandom(id->bytes, sizeof(*id), 0) == sizeof(*id) ? 0 : 1;
}

int ncclCommInitRank(void **comm, int size, Id id, int r) {
    const char *path = getenv("ANTFLY_TEST_SOCKET");
    struct sockaddr_un addr = {.sun_family = AF_UNIX};
    if (!path || strlen(path) >= sizeof(addr.sun_path) ||
        size != 2 || (r != 0 && r != 1)) return 1;
    strcpy(addr.sun_path, path);
    rank = r;
    fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return 1;
    if (rank == 0) {
        int listener = fd;
        if (bind(listener, (struct sockaddr *)&addr, sizeof(addr)) || listen(listener, 1)) return 1;
        fd = accept(listener, NULL, NULL);
        close(listener);
        Id other;
        if (fd < 0 || recv(fd, &other, sizeof(other), MSG_WAITALL) != sizeof(other) ||
            memcmp(&id, &other, sizeof(id))) return 1;
    } else {
        while (connect(fd, (struct sockaddr *)&addr, sizeof(addr))) {
            if (errno != ENOENT && errno != ECONNREFUSED) return 1;
            usleep(50000);
        }
        if (send(fd, &id, sizeof(id), MSG_NOSIGNAL) != sizeof(id)) return 1;
    }
    *comm = &fd;
    return 0;
}
int ncclCommGetAsyncError(void *comm, int *status) {
    *status = getenv("ANTFLY_TEST_ASYNC_ERROR") != NULL;
    return 0;
}
int ncclCommDestroy(void *comm) { return grouped; }
int ncclCommAbort(void *comm) { return 0; }
int ncclGroupStart(void) { return grouped++; }
int ncclGroupEnd(void) { return --grouped; }
const char *ncclGetErrorString(int code) { return "simulated transport failure"; }

static int exchange(const void *local, void *peer, size_t len) {
    if (rank == 0 && send(fd, local, len, MSG_NOSIGNAL) != (ssize_t)len) return 1;
    if (recv(fd, peer, len, MSG_WAITALL) != (ssize_t)len) return 1;
    return rank == 1 && send(fd, local, len, MSG_NOSIGNAL) != (ssize_t)len;
}

int ncclBroadcast(void *src, void *dst, size_t count, int dtype, int root,
                  void *comm, cudaStream_t stream) {
    uint64_t header[] = {count, dtype, root, grouped}, other[4];
    if (exchange(header, other, sizeof(header)) || memcmp(header, other, sizeof(header)) ||
        dtype != 1 || src != dst || !count || (root != 0 && root != 1) ||
        grouped || cudaStreamSynchronize(stream)) return 1;
    static unsigned char data[65536];
    for (size_t pos = 0; pos < count;) {
        size_t n = count - pos < sizeof(data) ? count - pos : sizeof(data);
        if (rank == root) {
            if (cudaMemcpy(data, (unsigned char *)src + pos, n, cudaMemcpyDeviceToHost) ||
                send(fd, data, n, MSG_NOSIGNAL) != (ssize_t)n) return 1;
        } else if (recv(fd, data, n, MSG_WAITALL) != (ssize_t)n ||
                   cudaMemcpy((unsigned char *)dst + pos, data, n, cudaMemcpyHostToDevice)) return 1;
        pos += n;
    }
    return 0;
}

int ncclAllReduce(void *src, void *dst, size_t count, int dtype, int op,
                  void *comm, cudaStream_t stream) {
    uint64_t header[] = {count, dtype, op, grouped}, other[4];
    if (exchange(header, other, sizeof(header)) || memcmp(header, other, sizeof(header)) ||
        dtype != 7 || src != dst || !count || (op != 0 && op != 2 && op != 4) ||
        (op == 4 && !grouped) || cudaStreamSynchronize(stream)) return 1;

    static float x[65536], y[65536];
    for (size_t pos = 0; pos < count;) {
        size_t n = count - pos < 65536 ? count - pos : 65536;
        size_t bytes = n * sizeof(float);
        if (cudaMemcpy(x, (float *)src + pos, bytes, cudaMemcpyDeviceToHost) ||
            exchange(x, y, bytes)) return 1;
        for (size_t i = 0; i < n; ++i) {
            x[i] = op == 2 ? (x[i] > y[i] ? x[i] : y[i]) :
                   (x[i] + y[i]) / (op == 4 ? 2 : 1);
        }
        if (cudaMemcpy((float *)dst + pos, x, bytes, cudaMemcpyHostToDevice)) return 1;
        pos += n;
    }
    return 0;
}
