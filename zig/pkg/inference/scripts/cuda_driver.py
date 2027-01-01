#!/usr/bin/env python3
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

"""Minimal ctypes binding to the CUDA Driver API shared by the CUDA check scripts."""

from __future__ import annotations

import ctypes
import os
from pathlib import Path
from typing import Callable, Iterable

CUDA_ERROR_NOT_FOUND = 500


class CudaError(RuntimeError):
    pass


class Cuda:
    """Dependency-free CUDA Driver API subset."""

    def __init__(self, required_capability: str | None = None) -> None:
        self.lib = ctypes.CDLL("libcuda.so.1")
        self._bind()
        self.check(self.cuInit(0), "cuInit")
        driver_version = ctypes.c_int()
        self.check(
            self.cuDriverGetVersion(ctypes.byref(driver_version)),
            "cuDriverGetVersion",
        )
        self.driver_version = driver_version.value
        device = ctypes.c_int()
        self.check(self.cuDeviceGet(ctypes.byref(device), 0), "cuDeviceGet")
        self.device = device.value
        name = ctypes.create_string_buffer(256)
        self.check(self.cuDeviceGetName(name, len(name), device), "cuDeviceGetName")
        self.device_name = name.value.decode("utf-8", errors="replace")
        major = ctypes.c_int()
        minor = ctypes.c_int()
        self.check(
            self.cuDeviceGetAttribute(ctypes.byref(major), 75, device),
            "cuDeviceGetAttribute(compute-major)",
        )
        self.check(
            self.cuDeviceGetAttribute(ctypes.byref(minor), 76, device),
            "cuDeviceGetAttribute(compute-minor)",
        )
        self.compute_capability = f"{major.value}.{minor.value}"
        if (
            required_capability is not None
            and self.compute_capability != required_capability
        ):
            raise CudaError(
                f"expected CUDA capability {required_capability}; found {self.compute_capability}"
            )
        context = ctypes.c_void_p()
        self.check(self.cuCtxCreate(ctypes.byref(context), 0, device), "cuCtxCreate_v2")
        self.context = context
        self.allocations: list[int] = []
        self.modules: list[ctypes.c_void_p] = []

    def _bind(self) -> None:
        def bind(name: str, args: list[object], result: object = ctypes.c_int):
            fn = getattr(self.lib, name)
            fn.argtypes = args
            fn.restype = result
            return fn

        self.cuInit = bind("cuInit", [ctypes.c_uint])
        self.cuDriverGetVersion = bind(
            "cuDriverGetVersion", [ctypes.POINTER(ctypes.c_int)]
        )
        self.cuDeviceGet = bind(
            "cuDeviceGet", [ctypes.POINTER(ctypes.c_int), ctypes.c_int]
        )
        self.cuDeviceGetName = bind(
            "cuDeviceGetName", [ctypes.c_char_p, ctypes.c_int, ctypes.c_int]
        )
        self.cuDeviceGetAttribute = bind(
            "cuDeviceGetAttribute",
            [ctypes.POINTER(ctypes.c_int), ctypes.c_int, ctypes.c_int],
        )
        self.cuCtxCreate = bind(
            "cuCtxCreate_v2",
            [ctypes.POINTER(ctypes.c_void_p), ctypes.c_uint, ctypes.c_int],
        )
        self.cuCtxDestroy = bind("cuCtxDestroy_v2", [ctypes.c_void_p])
        self.cuCtxSynchronize = bind("cuCtxSynchronize", [])
        self.cuModuleLoad = bind(
            "cuModuleLoad",
            [ctypes.POINTER(ctypes.c_void_p), ctypes.c_char_p],
        )
        self.cuModuleUnload = bind("cuModuleUnload", [ctypes.c_void_p])
        self.cuModuleGetFunction = bind(
            "cuModuleGetFunction",
            [ctypes.POINTER(ctypes.c_void_p), ctypes.c_void_p, ctypes.c_char_p],
        )
        self.cuMemAlloc = bind(
            "cuMemAlloc_v2", [ctypes.POINTER(ctypes.c_uint64), ctypes.c_size_t]
        )
        self.cuMemFree = bind("cuMemFree_v2", [ctypes.c_uint64])
        self.cuFuncSetAttribute = bind(
            "cuFuncSetAttribute", [ctypes.c_void_p, ctypes.c_int, ctypes.c_int]
        )
        self.cuMemcpyHtoD = bind(
            "cuMemcpyHtoD_v2",
            [ctypes.c_uint64, ctypes.c_void_p, ctypes.c_size_t],
        )
        self.cuMemcpyDtoH = bind(
            "cuMemcpyDtoH_v2",
            [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_size_t],
        )
        self.cuLaunchKernel = bind(
            "cuLaunchKernel",
            [
                ctypes.c_void_p,
                ctypes.c_uint,
                ctypes.c_uint,
                ctypes.c_uint,
                ctypes.c_uint,
                ctypes.c_uint,
                ctypes.c_uint,
                ctypes.c_uint,
                ctypes.c_void_p,
                ctypes.POINTER(ctypes.c_void_p),
                ctypes.POINTER(ctypes.c_void_p),
            ],
        )
        self.cuEventCreate = bind(
            "cuEventCreate", [ctypes.POINTER(ctypes.c_void_p), ctypes.c_uint]
        )
        self.cuEventRecord = bind("cuEventRecord", [ctypes.c_void_p, ctypes.c_void_p])
        self.cuEventSynchronize = bind("cuEventSynchronize", [ctypes.c_void_p])
        self.cuEventElapsedTime = bind(
            "cuEventElapsedTime",
            [ctypes.POINTER(ctypes.c_float), ctypes.c_void_p, ctypes.c_void_p],
        )
        self.cuEventDestroy = bind("cuEventDestroy_v2", [ctypes.c_void_p])
        self.cuGetErrorName = bind(
            "cuGetErrorName", [ctypes.c_int, ctypes.POINTER(ctypes.c_char_p)]
        )
        self.cuGetErrorString = bind(
            "cuGetErrorString", [ctypes.c_int, ctypes.POINTER(ctypes.c_char_p)]
        )

    def check(self, code: int, operation: str) -> None:
        if code == 0:
            return
        name = ctypes.c_char_p()
        detail = ctypes.c_char_p()
        self.cuGetErrorName(code, ctypes.byref(name))
        self.cuGetErrorString(code, ctypes.byref(detail))
        raise CudaError(
            f"{operation}: {name.value.decode() if name.value else code}: "
            f"{detail.value.decode() if detail.value else 'unknown CUDA error'}"
        )

    def load_module(self, path: Path) -> ctypes.c_void_p:
        module = ctypes.c_void_p()
        self.check(
            self.cuModuleLoad(ctypes.byref(module), os.fsencode(path)),
            f"cuModuleLoad({path})",
        )
        self.modules.append(module)
        return module

    def function(self, module: ctypes.c_void_p, name: str) -> ctypes.c_void_p:
        function = ctypes.c_void_p()
        code = self.cuModuleGetFunction(
            ctypes.byref(function), module, name.encode("ascii")
        )
        # Images built before the rename export termite_ entry points.
        # Resolve the spelling separately for each module.
        if code == CUDA_ERROR_NOT_FOUND and name.startswith("antfly_"):
            name = "termite_" + name[len("antfly_") :]
            code = self.cuModuleGetFunction(
                ctypes.byref(function), module, name.encode("ascii")
            )
        self.check(code, f"cuModuleGetFunction({name})")
        return function

    def alloc(self, size: int) -> int:
        pointer = ctypes.c_uint64()
        self.check(self.cuMemAlloc(ctypes.byref(pointer), size), "cuMemAlloc_v2")
        self.allocations.append(pointer.value)
        return pointer.value

    def free(self, pointer: int) -> None:
        if pointer in self.allocations:
            self.check(self.cuMemFree(pointer), "cuMemFree_v2")
            self.allocations.remove(pointer)

    def upload(self, pointer: int, data: bytes | bytearray) -> None:
        image = (ctypes.c_ubyte * len(data)).from_buffer_copy(data)
        self.check(
            self.cuMemcpyHtoD(pointer, ctypes.cast(image, ctypes.c_void_p), len(data)),
            "cuMemcpyHtoD_v2",
        )

    def download(self, pointer: int, size: int) -> bytes:
        image = (ctypes.c_ubyte * size)()
        self.check(
            self.cuMemcpyDtoH(ctypes.cast(image, ctypes.c_void_p), pointer, size),
            "cuMemcpyDtoH_v2",
        )
        return bytes(image)

    def launch(
        self,
        function: ctypes.c_void_p,
        grid: tuple[int, int, int],
        block: tuple[int, int, int],
        arguments: Iterable[ctypes._SimpleCData],
        shared_bytes: int = 0,
    ) -> None:
        values = list(arguments)
        params = (ctypes.c_void_p * len(values))(
            *(ctypes.cast(ctypes.byref(value), ctypes.c_void_p) for value in values)
        )
        self.check(
            self.cuLaunchKernel(
                function,
                *grid,
                *block,
                shared_bytes,
                None,
                params,
                None,
            ),
            "cuLaunchKernel",
        )

    def synchronize(self) -> None:
        self.check(self.cuCtxSynchronize(), "cuCtxSynchronize")

    def time(self, launches: int, operation: Callable[[], None]) -> float:
        start = ctypes.c_void_p()
        stop = ctypes.c_void_p()
        self.check(self.cuEventCreate(ctypes.byref(start), 0), "cuEventCreate")
        self.check(self.cuEventCreate(ctypes.byref(stop), 0), "cuEventCreate")
        try:
            self.check(self.cuEventRecord(start, None), "cuEventRecord(start)")
            for _ in range(launches):
                operation()
            self.check(self.cuEventRecord(stop, None), "cuEventRecord(stop)")
            self.check(self.cuEventSynchronize(stop), "cuEventSynchronize")
            elapsed = ctypes.c_float()
            self.check(
                self.cuEventElapsedTime(ctypes.byref(elapsed), start, stop),
                "cuEventElapsedTime",
            )
            return elapsed.value * 1000.0 / launches
        finally:
            self.cuEventDestroy(start)
            self.cuEventDestroy(stop)

    def close(self) -> None:
        for pointer in reversed(self.allocations):
            self.cuMemFree(pointer)
        self.allocations.clear()
        for module in reversed(self.modules):
            self.cuModuleUnload(module)
        self.modules.clear()
        if getattr(self, "context", None):
            self.cuCtxDestroy(self.context)
            self.context = None


def u32(value: int) -> ctypes.c_uint:
    return ctypes.c_uint(value)


def ptr(value: int) -> ctypes.c_uint64:
    return ctypes.c_uint64(value)
