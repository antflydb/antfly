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

const std = @import("std");

const Memset2D32Async = *const fn (dst: CUdeviceptr, pitch_bytes: usize, bits: c_uint, columns: usize, rows: usize, stream: CUstream) callconv(.c) CUresult;
pub const CUresult = c_int;
pub const CUdevice = c_int;
pub const CUdeviceptr = u64;
pub const CUcontext = ?*anyopaque;
pub const CUstream = ?*anyopaque;
pub const CUmodule = ?*anyopaque;
// CUDA exposes an opaque pointer, but its function identity is distinct from
// modules and request contexts. Preserve the C pointer ABI without erasing the
// type used by the bundled-function registry.
pub const CUfunction = ?*opaque {};
pub const CUgraph = ?*anyopaque;
pub const CUgraphExec = ?*anyopaque;
pub const CUgraphNode = ?*anyopaque;
pub const CUevent = ?*anyopaque;
pub const CUjit_option = c_uint;
pub const CUstreamCaptureMode = c_uint;
pub const CUstreamCaptureStatus = c_uint;
pub const CUgraphGetNodesFn = *const fn (CUgraph, ?[*]CUgraphNode, *usize) callconv(.c) CUresult;
pub const CUgraphNodeGetTypeFn = *const fn (CUgraphNode, *c_uint) callconv(.c) CUresult;
pub const CUgraphChildGraphNodeGetGraphFn = *const fn (CUgraphNode, *CUgraph) callconv(.c) CUresult;
pub const CU_GRAPH_NODE_TYPE_KERNEL: c_uint = 0;
pub const CU_GRAPH_NODE_TYPE_MEMCPY: c_uint = 1;
pub const CU_GRAPH_NODE_TYPE_MEMSET: c_uint = 2;
pub const CU_GRAPH_NODE_TYPE_EMPTY: c_uint = 5;
/// `CUDA_KERNEL_NODE_PARAMS_v2`.
pub const CUDA_KERNEL_NODE_PARAMS = extern struct {
    func: CUfunction = null,
    gridDimX: c_uint = 0,
    gridDimY: c_uint = 0,
    gridDimZ: c_uint = 0,
    blockDimX: c_uint = 0,
    blockDimY: c_uint = 0,
    blockDimZ: c_uint = 0,
    sharedMemBytes: c_uint = 0,
    kernelParams: ?[*]?*const anyopaque = null,
    extra: ?[*]?*anyopaque = null,
    kern: ?*anyopaque = null,
    ctx: ?*anyopaque = null,
};
pub const CUDA_MEMCPY3D = extern struct {
    srcXInBytes: usize = 0,
    srcY: usize = 0,
    srcZ: usize = 0,
    srcLOD: usize = 0,
    srcMemoryType: c_uint = 0,
    srcHost: ?*const anyopaque = null,
    srcDevice: CUdeviceptr = 0,
    srcArray: ?*anyopaque = null,
    reserved0: ?*anyopaque = null,
    srcPitch: usize = 0,
    srcHeight: usize = 0,
    dstXInBytes: usize = 0,
    dstY: usize = 0,
    dstZ: usize = 0,
    dstLOD: usize = 0,
    dstMemoryType: c_uint = 0,
    dstHost: ?*anyopaque = null,
    dstDevice: CUdeviceptr = 0,
    dstArray: ?*anyopaque = null,
    reserved1: ?*anyopaque = null,
    dstPitch: usize = 0,
    dstHeight: usize = 0,
    WidthInBytes: usize = 0,
    Height: usize = 0,
    Depth: usize = 0,
};
pub const CUDA_MEMSET_NODE_PARAMS = extern struct {
    dst: CUdeviceptr = 0,
    pitch: usize = 0,
    value: c_uint = 0,
    elementSize: c_uint = 0,
    width: usize = 0,
    height: usize = 0,
};
pub const CUgraphKernelNodeGetParamsFn = *const fn (CUgraphNode, *CUDA_KERNEL_NODE_PARAMS) callconv(.c) CUresult;
pub const CUgraphMemcpyNodeGetParamsFn = *const fn (CUgraphNode, *CUDA_MEMCPY3D) callconv(.c) CUresult;
pub const CUgraphMemsetNodeGetParamsFn = *const fn (CUgraphNode, *CUDA_MEMSET_NODE_PARAMS) callconv(.c) CUresult;
pub const CUfuncGetParamInfoFn = *const fn (CUfunction, usize, *usize, *usize) callconv(.c) CUresult;
pub const CUfuncGetNameFn = *const fn (*?[*:0]const u8, CUfunction) callconv(.c) CUresult;

pub const CUgraphExecUpdateResult = c_uint;
pub const CUgraphInstantiateResult = c_uint;
pub const CUDA_SUCCESS: CUresult = 0;
pub const CUDA_ERROR_OUT_OF_MEMORY: CUresult = 2;
pub const CUDA_ERROR_NO_DEVICE: CUresult = 100;
pub const CU_EVENT_DEFAULT: c_uint = 0;
pub const CU_EVENT_DISABLE_TIMING: c_uint = 2;

pub const CU_STREAM_CAPTURE_MODE_GLOBAL: CUstreamCaptureMode = 0;
pub const CU_STREAM_CAPTURE_MODE_THREAD_LOCAL: CUstreamCaptureMode = 1;
pub const CU_STREAM_CAPTURE_MODE_RELAXED: CUstreamCaptureMode = 2;

pub const CU_STREAM_CAPTURE_STATUS_NONE: CUstreamCaptureStatus = 0;
pub const CU_STREAM_CAPTURE_STATUS_ACTIVE: CUstreamCaptureStatus = 1;
pub const CU_STREAM_CAPTURE_STATUS_INVALIDATED: CUstreamCaptureStatus = 2;

pub const CU_GRAPH_EXEC_UPDATE_SUCCESS: CUgraphExecUpdateResult = 0;
pub const CU_GRAPH_EXEC_UPDATE_ERROR: CUgraphExecUpdateResult = 1;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_TOPOLOGY_CHANGED: CUgraphExecUpdateResult = 2;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_NODE_TYPE_CHANGED: CUgraphExecUpdateResult = 3;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_FUNCTION_CHANGED: CUgraphExecUpdateResult = 4;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_PARAMETERS_CHANGED: CUgraphExecUpdateResult = 5;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_NOT_SUPPORTED: CUgraphExecUpdateResult = 6;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_UNSUPPORTED_FUNCTION_CHANGE: CUgraphExecUpdateResult = 7;
pub const CU_GRAPH_EXEC_UPDATE_ERROR_ATTRIBUTES_CHANGED: CUgraphExecUpdateResult = 8;

pub const CUDA_GRAPH_INSTANTIATE_SUCCESS: CUgraphInstantiateResult = 0;
pub const CUDA_GRAPH_INSTANTIATE_ERROR: CUgraphInstantiateResult = 1;
pub const CUDA_GRAPH_INSTANTIATE_INVALID_STRUCTURE: CUgraphInstantiateResult = 2;
pub const CUDA_GRAPH_INSTANTIATE_NODE_OPERATION_NOT_SUPPORTED: CUgraphInstantiateResult = 3;
pub const CUDA_GRAPH_INSTANTIATE_MULTIPLE_CTXS_NOT_SUPPORTED: CUgraphInstantiateResult = 4;
pub const CUDA_GRAPH_INSTANTIATE_CONDITIONAL_HANDLE_UNUSED: CUgraphInstantiateResult = 5;

pub const CUgraphExecUpdateResultInfo = extern struct {
    result: CUgraphExecUpdateResult = CU_GRAPH_EXEC_UPDATE_ERROR,
    errorNode: CUgraphNode = null,
    errorFromNode: CUgraphNode = null,
};

pub const CUgraphExecUpdateFn = *const fn (
    hGraphExec: CUgraphExec,
    hGraph: CUgraph,
    resultInfo: *CUgraphExecUpdateResultInfo,
) callconv(.c) CUresult;

const MemcpyLocation = extern struct {
    kind: c_int = 0,
    id: c_int = 0,
};

pub const MemcpyAttributes = extern struct {
    source_access_order: c_int = 1, // CU_MEMCPY_SRC_ACCESS_ORDER_STREAM
    source_location: MemcpyLocation = .{},
    destination_location: MemcpyLocation = .{},
    flags: c_uint = 0,
};

pub const MemcpyBatchAsync = *const fn (
    destinations: [*]CUdeviceptr,
    sources: [*]CUdeviceptr,
    sizes: [*]usize,
    count: usize,
    attributes: [*]MemcpyAttributes,
    attribute_indices: [*]usize,
    num_attributes: usize,
    stream: CUstream,
) callconv(.c) CUresult;

pub const CUDA_GRAPH_INSTANTIATE_PARAMS = extern struct {
    flags: c_ulonglong = 0,
    hUploadStream: CUstream = null,
    hErrNode_out: CUgraphNode = null,
    result_out: CUgraphInstantiateResult = CUDA_GRAPH_INSTANTIATE_SUCCESS,
};

pub const CU_JIT_INFO_LOG_BUFFER: CUjit_option = 3;
pub const CU_JIT_INFO_LOG_BUFFER_SIZE_BYTES: CUjit_option = 4;
pub const CU_JIT_ERROR_LOG_BUFFER: CUjit_option = 5;
pub const CU_JIT_ERROR_LOG_BUFFER_SIZE_BYTES: CUjit_option = 6;

pub const Error = @import("driver_contract.zig").Error || error{
    CudaUnavailable,
    CudaSymbolMissing,
    CudaDriverError,
    CudaHostAllocationFailed,
    CudaMemoryLimitExceeded,
    CudaKernelUnavailable,
    NoCudaDevices,
    InvalidCudaState,
};

pub const CudaDriver = struct {
    lib: std.DynLib,
    fns: Table,

    pub const Table = struct {
        cuInit: *const fn (flags: c_uint) callconv(.c) CUresult,
        cuDriverGetVersion: *const fn (driverVersion: *c_int) callconv(.c) CUresult,
        cuDeviceGetCount: *const fn (count: *c_int) callconv(.c) CUresult,
        cuDeviceGet: *const fn (device: *CUdevice, ordinal: c_int) callconv(.c) CUresult,
        cuDeviceTotalMem: ?*const fn (bytes: *usize, dev: CUdevice) callconv(.c) CUresult = null,
        cuDeviceGetAttribute: ?*const fn (value: *c_int, attrib: c_int, device: CUdevice) callconv(.c) CUresult = null,
        cuDeviceGetName: *const fn (name: [*]u8, len: c_int, dev: CUdevice) callconv(.c) CUresult,
        cuDeviceComputeCapability: *const fn (major: *c_int, minor: *c_int, dev: CUdevice) callconv(.c) CUresult,
        cuDevicePrimaryCtxRetain: *const fn (pctx: *CUcontext, dev: CUdevice) callconv(.c) CUresult,
        cuDevicePrimaryCtxRelease: *const fn (dev: CUdevice) callconv(.c) CUresult,
        cuDevicePrimaryCtxGetState: ?*const fn (dev: CUdevice, flags: *c_uint, active: *c_int) callconv(.c) CUresult = null,
        cuCtxGetCurrent: ?*const fn (*CUcontext) callconv(.c) CUresult = null,
        cuCtxSynchronize: ?*const fn () callconv(.c) CUresult = null,
        cuCtxSetCurrent: *const fn (ctx: CUcontext) callconv(.c) CUresult,
        cuStreamCreate: *const fn (phStream: *CUstream, flags: c_uint) callconv(.c) CUresult,
        cuStreamBeginCapture: *const fn (hStream: CUstream, mode: CUstreamCaptureMode) callconv(.c) CUresult,
        cuStreamEndCapture: *const fn (hStream: CUstream, phGraph: *CUgraph) callconv(.c) CUresult,
        cuStreamIsCapturing: ?*const fn (hStream: CUstream, captureStatus: *CUstreamCaptureStatus) callconv(.c) CUresult,
        cuStreamSynchronize: *const fn (hStream: CUstream) callconv(.c) CUresult,
        cuStreamWaitEvent: *const fn (hStream: CUstream, hEvent: CUevent, flags: c_uint) callconv(.c) CUresult,
        cuStreamDestroy: *const fn (hStream: CUstream) callconv(.c) CUresult,
        cuEventCreate: *const fn (phEvent: *CUevent, flags: c_uint) callconv(.c) CUresult,
        cuEventRecord: *const fn (hEvent: CUevent, hStream: CUstream) callconv(.c) CUresult,
        cuEventQuery: *const fn (CUevent) callconv(.c) CUresult,
        cuEventSynchronize: *const fn (hEvent: CUevent) callconv(.c) CUresult,
        cuEventElapsedTime: *const fn (pMilliseconds: *f32, hStart: CUevent, hEnd: CUevent) callconv(.c) CUresult,
        cuEventDestroy: *const fn (hEvent: CUevent) callconv(.c) CUresult,
        cuMemGetInfo: *const fn (free_bytes: *usize, total_bytes: *usize) callconv(.c) CUresult,
        cuMemAlloc: *const fn (dptr: *CUdeviceptr, bytesize: usize) callconv(.c) CUresult,
        cuMemAllocManaged: ?*const fn (*CUdeviceptr, usize, c_uint) callconv(.c) CUresult = null,
        cuMemFree: *const fn (dptr: CUdeviceptr) callconv(.c) CUresult,
        cuMemAllocHost: ?*const fn (pp: *?*anyopaque, bytesize: usize) callconv(.c) CUresult,
        cuMemHostAlloc: ?*const fn (pp: *?*anyopaque, bytesize: usize, flags: c_uint) callconv(.c) CUresult = null,
        cuMemHostGetDevicePointer: ?*const fn (pdptr: *CUdeviceptr, p: ?*anyopaque, flags: c_uint) callconv(.c) CUresult = null,
        cuMemFreeHost: ?*const fn (p: ?*anyopaque) callconv(.c) CUresult,
        cuMemcpyHtoDAsync: *const fn (dstDevice: CUdeviceptr, srcHost: ?*const anyopaque, ByteCount: usize, hStream: CUstream) callconv(.c) CUresult,
        cuMemcpyDtoHAsync: *const fn (dstHost: ?*anyopaque, srcDevice: CUdeviceptr, ByteCount: usize, hStream: CUstream) callconv(.c) CUresult,
        cuMemcpyDtoDAsync: *const fn (dstDevice: CUdeviceptr, srcDevice: CUdeviceptr, ByteCount: usize, hStream: CUstream) callconv(.c) CUresult,
        cuMemsetD2D32Async: ?Memset2D32Async = null,
        // Only v2 has this argument list. Earlier drivers keep the ordinary copy path.
        cuMemcpyBatchAsync: ?MemcpyBatchAsync = null,
        cuModuleLoadDataEx: *const fn (module: *CUmodule, image: ?*const anyopaque, numOptions: c_uint, options: ?[*]CUjit_option, optionValues: ?[*]?*anyopaque) callconv(.c) CUresult,
        cuModuleUnload: *const fn (hmod: CUmodule) callconv(.c) CUresult,
        cuModuleGetFunction: *const fn (hfunc: *CUfunction, hmod: CUmodule, name: [*:0]const u8) callconv(.c) CUresult,
        cuFuncSetAttribute: ?*const fn (hfunc: CUfunction, attrib: c_int, value: c_int) callconv(.c) CUresult,
        cuLaunchKernel: *const fn (
            f: CUfunction,
            gridDimX: c_uint,
            gridDimY: c_uint,
            gridDimZ: c_uint,
            blockDimX: c_uint,
            blockDimY: c_uint,
            blockDimZ: c_uint,
            sharedMemBytes: c_uint,
            hStream: CUstream,
            kernelParams: ?[*]?*anyopaque,
            extra: ?[*]?*anyopaque,
        ) callconv(.c) CUresult,
        cuLaunchCooperativeKernel: ?*const fn (f: CUfunction, gridDimX: c_uint, gridDimY: c_uint, gridDimZ: c_uint, blockDimX: c_uint, blockDimY: c_uint, blockDimZ: c_uint, sharedMemBytes: c_uint, hStream: CUstream, kernelParams: ?[*]?*anyopaque) callconv(.c) CUresult = null,
        cuOccupancyMaxActiveBlocksPerMultiprocessor: ?*const fn (numBlocks: *c_int, func: CUfunction, blockSize: c_int, dynamicSMemSize: usize) callconv(.c) CUresult = null,
        cuGraphGetNodes: ?CUgraphGetNodesFn = null,
        cuGraphNodeGetType: ?CUgraphNodeGetTypeFn = null,
        cuGraphChildGraphNodeGetGraph: ?CUgraphChildGraphNodeGetGraphFn = null,
        cuGraphKernelNodeGetParams: ?CUgraphKernelNodeGetParamsFn = null,
        cuGraphMemcpyNodeGetParams: ?CUgraphMemcpyNodeGetParamsFn = null,
        cuGraphMemsetNodeGetParams: ?CUgraphMemsetNodeGetParamsFn = null,
        cuFuncGetParamInfo: ?CUfuncGetParamInfoFn = null,
        cuFuncGetName: ?CUfuncGetNameFn = null,
        cuGraphInstantiate: *const fn (phGraphExec: *CUgraphExec, hGraph: CUgraph, flags: c_ulonglong) callconv(.c) CUresult,
        cuGraphInstantiateWithParams: ?*const fn (phGraphExec: *CUgraphExec, hGraph: CUgraph, instantiateParams: *CUDA_GRAPH_INSTANTIATE_PARAMS) callconv(.c) CUresult,
        cuGraphExecUpdate: ?CUgraphExecUpdateFn,
        cuGraphLaunch: *const fn (hGraphExec: CUgraphExec, hStream: CUstream) callconv(.c) CUresult,
        cuGraphExecDestroy: *const fn (hGraphExec: CUgraphExec) callconv(.c) CUresult,
        cuGraphDestroy: *const fn (hGraph: CUgraph) callconv(.c) CUresult,
        cuGetErrorName: *const fn (error_: CUresult, pStr: *?[*:0]const u8) callconv(.c) CUresult,
        cuGetErrorString: *const fn (error_: CUresult, pStr: *?[*:0]const u8) callconv(.c) CUresult,
    };

    pub fn open() Error!CudaDriver {
        var lib = std.DynLib.open("libcuda.so.1") catch return error.CudaUnavailable;
        errdefer lib.close();
        return .{
            .lib = lib,
            .fns = .{
                .cuInit = lookup(&lib, @TypeOf(@as(Table, undefined).cuInit), "cuInit") catch return error.CudaSymbolMissing,
                .cuDriverGetVersion = lookup(&lib, @TypeOf(@as(Table, undefined).cuDriverGetVersion), "cuDriverGetVersion") catch return error.CudaSymbolMissing,
                .cuDeviceGetCount = lookup(&lib, @TypeOf(@as(Table, undefined).cuDeviceGetCount), "cuDeviceGetCount") catch return error.CudaSymbolMissing,
                .cuDeviceGet = lookup(&lib, @TypeOf(@as(Table, undefined).cuDeviceGet), "cuDeviceGet") catch return error.CudaSymbolMissing,
                .cuDeviceTotalMem = lookupOptional(&lib, *const fn (bytes: *usize, dev: CUdevice) callconv(.c) CUresult, "cuDeviceTotalMem_v2"),
                .cuDeviceGetAttribute = lookupOptional(&lib, *const fn (value: *c_int, attrib: c_int, device: CUdevice) callconv(.c) CUresult, "cuDeviceGetAttribute"),
                .cuDeviceGetName = lookup(&lib, @TypeOf(@as(Table, undefined).cuDeviceGetName), "cuDeviceGetName") catch return error.CudaSymbolMissing,
                .cuDeviceComputeCapability = lookup(&lib, @TypeOf(@as(Table, undefined).cuDeviceComputeCapability), "cuDeviceComputeCapability") catch return error.CudaSymbolMissing,
                .cuDevicePrimaryCtxRetain = lookup(&lib, @TypeOf(@as(Table, undefined).cuDevicePrimaryCtxRetain), "cuDevicePrimaryCtxRetain") catch return error.CudaSymbolMissing,
                .cuDevicePrimaryCtxRelease = lookup(&lib, @TypeOf(@as(Table, undefined).cuDevicePrimaryCtxRelease), "cuDevicePrimaryCtxRelease") catch return error.CudaSymbolMissing,
                .cuDevicePrimaryCtxGetState = lookupOptional(&lib, *const fn (CUdevice, *c_uint, *c_int) callconv(.c) CUresult, "cuDevicePrimaryCtxGetState"),
                .cuCtxGetCurrent = lookupOptional(&lib, *const fn (*CUcontext) callconv(.c) CUresult, "cuCtxGetCurrent"),
                .cuCtxSynchronize = lookupOptional(&lib, *const fn () callconv(.c) CUresult, "cuCtxSynchronize"),
                .cuCtxSetCurrent = lookup(&lib, @TypeOf(@as(Table, undefined).cuCtxSetCurrent), "cuCtxSetCurrent") catch return error.CudaSymbolMissing,
                .cuStreamCreate = lookup(&lib, @TypeOf(@as(Table, undefined).cuStreamCreate), "cuStreamCreate") catch return error.CudaSymbolMissing,
                .cuStreamBeginCapture = lookup(&lib, @TypeOf(@as(Table, undefined).cuStreamBeginCapture), "cuStreamBeginCapture_v2") catch return error.CudaSymbolMissing,
                .cuStreamEndCapture = lookup(&lib, @TypeOf(@as(Table, undefined).cuStreamEndCapture), "cuStreamEndCapture") catch return error.CudaSymbolMissing,
                .cuStreamIsCapturing = lookupOptional(&lib, *const fn (hStream: CUstream, captureStatus: *CUstreamCaptureStatus) callconv(.c) CUresult, "cuStreamIsCapturing"),
                .cuStreamSynchronize = lookup(&lib, @TypeOf(@as(Table, undefined).cuStreamSynchronize), "cuStreamSynchronize") catch return error.CudaSymbolMissing,
                .cuStreamWaitEvent = lookup(&lib, @TypeOf(@as(Table, undefined).cuStreamWaitEvent), "cuStreamWaitEvent") catch return error.CudaSymbolMissing,
                .cuStreamDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cuStreamDestroy), "cuStreamDestroy") catch return error.CudaSymbolMissing,
                .cuEventCreate = lookup(&lib, @TypeOf(@as(Table, undefined).cuEventCreate), "cuEventCreate") catch return error.CudaSymbolMissing,
                .cuEventQuery = lookup(&lib, @TypeOf(@as(Table, undefined).cuEventQuery), "cuEventQuery") catch return error.CudaSymbolMissing,
                .cuEventRecord = lookup(&lib, @TypeOf(@as(Table, undefined).cuEventRecord), "cuEventRecord") catch return error.CudaSymbolMissing,
                .cuEventSynchronize = lookup(&lib, @TypeOf(@as(Table, undefined).cuEventSynchronize), "cuEventSynchronize") catch return error.CudaSymbolMissing,
                .cuEventElapsedTime = lookup(&lib, @TypeOf(@as(Table, undefined).cuEventElapsedTime), "cuEventElapsedTime") catch return error.CudaSymbolMissing,
                .cuEventDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cuEventDestroy), "cuEventDestroy") catch return error.CudaSymbolMissing,
                .cuMemGetInfo = lookup(&lib, @TypeOf(@as(Table, undefined).cuMemGetInfo), "cuMemGetInfo_v2") catch return error.CudaSymbolMissing,
                .cuMemAlloc = lookup(&lib, @TypeOf(@as(Table, undefined).cuMemAlloc), "cuMemAlloc_v2") catch return error.CudaSymbolMissing,
                .cuMemFree = lookup(&lib, @TypeOf(@as(Table, undefined).cuMemFree), "cuMemFree_v2") catch return error.CudaSymbolMissing,
                .cuMemAllocManaged = lookupOptional(&lib, *const fn (*CUdeviceptr, usize, c_uint) callconv(.c) CUresult, "cuMemAllocManaged"),
                .cuMemAllocHost = lookupOptional(&lib, *const fn (pp: *?*anyopaque, bytesize: usize) callconv(.c) CUresult, "cuMemAllocHost_v2"),
                .cuMemHostAlloc = lookupOptional(&lib, *const fn (pp: *?*anyopaque, bytesize: usize, flags: c_uint) callconv(.c) CUresult, "cuMemHostAlloc"),
                .cuMemHostGetDevicePointer = lookupOptional(&lib, *const fn (pdptr: *CUdeviceptr, p: ?*anyopaque, flags: c_uint) callconv(.c) CUresult, "cuMemHostGetDevicePointer_v2"),
                .cuMemFreeHost = lookupOptional(&lib, *const fn (p: ?*anyopaque) callconv(.c) CUresult, "cuMemFreeHost"),
                .cuMemcpyHtoDAsync = lookup(&lib, @TypeOf(@as(Table, undefined).cuMemcpyHtoDAsync), "cuMemcpyHtoDAsync_v2") catch return error.CudaSymbolMissing,
                .cuMemcpyDtoHAsync = lookup(&lib, @TypeOf(@as(Table, undefined).cuMemcpyDtoHAsync), "cuMemcpyDtoHAsync_v2") catch return error.CudaSymbolMissing,
                .cuMemcpyDtoDAsync = lookup(&lib, @TypeOf(@as(Table, undefined).cuMemcpyDtoDAsync), "cuMemcpyDtoDAsync_v2") catch return error.CudaSymbolMissing,
                .cuMemsetD2D32Async = lookupOptional(&lib, Memset2D32Async, "cuMemsetD2D32Async"),
                .cuMemcpyBatchAsync = lookupOptional(&lib, MemcpyBatchAsync, "cuMemcpyBatchAsync_v2"),
                .cuModuleLoadDataEx = lookup(&lib, @TypeOf(@as(Table, undefined).cuModuleLoadDataEx), "cuModuleLoadDataEx") catch return error.CudaSymbolMissing,
                .cuModuleUnload = lookup(&lib, @TypeOf(@as(Table, undefined).cuModuleUnload), "cuModuleUnload") catch return error.CudaSymbolMissing,
                .cuModuleGetFunction = lookup(&lib, @TypeOf(@as(Table, undefined).cuModuleGetFunction), "cuModuleGetFunction") catch return error.CudaSymbolMissing,
                .cuFuncSetAttribute = lookupOptional(&lib, *const fn (hfunc: CUfunction, attrib: c_int, value: c_int) callconv(.c) CUresult, "cuFuncSetAttribute"),
                .cuLaunchKernel = lookup(&lib, @TypeOf(@as(Table, undefined).cuLaunchKernel), "cuLaunchKernel") catch return error.CudaSymbolMissing,
                .cuLaunchCooperativeKernel = lookupOptional(&lib, *const fn (CUfunction, c_uint, c_uint, c_uint, c_uint, c_uint, c_uint, c_uint, CUstream, ?[*]?*anyopaque) callconv(.c) CUresult, "cuLaunchCooperativeKernel"),
                .cuOccupancyMaxActiveBlocksPerMultiprocessor = lookupOptional(&lib, *const fn (*c_int, CUfunction, c_int, usize) callconv(.c) CUresult, "cuOccupancyMaxActiveBlocksPerMultiprocessor"),
                .cuGraphGetNodes = lookupOptional(&lib, CUgraphGetNodesFn, "cuGraphGetNodes"),
                .cuGraphNodeGetType = lookupOptional(&lib, CUgraphNodeGetTypeFn, "cuGraphNodeGetType"),
                .cuGraphChildGraphNodeGetGraph = lookupOptional(&lib, CUgraphChildGraphNodeGetGraphFn, "cuGraphChildGraphNodeGetGraph"),
                // The `_v2` entry takes the struct with `kern` and `ctx`; the
                // unversioned one is the shorter CUDA 11 layout.
                .cuGraphKernelNodeGetParams = lookupOptional(&lib, CUgraphKernelNodeGetParamsFn, "cuGraphKernelNodeGetParams_v2"),
                .cuGraphMemcpyNodeGetParams = lookupOptional(&lib, CUgraphMemcpyNodeGetParamsFn, "cuGraphMemcpyNodeGetParams"),
                .cuGraphMemsetNodeGetParams = lookupOptional(&lib, CUgraphMemsetNodeGetParamsFn, "cuGraphMemsetNodeGetParams"),
                .cuFuncGetParamInfo = lookupOptional(&lib, CUfuncGetParamInfoFn, "cuFuncGetParamInfo"),
                .cuFuncGetName = lookupOptional(&lib, CUfuncGetNameFn, "cuFuncGetName"),
                .cuGraphInstantiate = lookup(&lib, @TypeOf(@as(Table, undefined).cuGraphInstantiate), "cuGraphInstantiateWithFlags") catch return error.CudaSymbolMissing,
                .cuGraphInstantiateWithParams = lookupOptional(&lib, *const fn (phGraphExec: *CUgraphExec, hGraph: CUgraph, instantiateParams: *CUDA_GRAPH_INSTANTIATE_PARAMS) callconv(.c) CUresult, "cuGraphInstantiateWithParams"),
                .cuGraphExecUpdate = lookupGraphExecUpdate(&lib),
                .cuGraphLaunch = lookup(&lib, @TypeOf(@as(Table, undefined).cuGraphLaunch), "cuGraphLaunch") catch return error.CudaSymbolMissing,
                .cuGraphExecDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cuGraphExecDestroy), "cuGraphExecDestroy") catch return error.CudaSymbolMissing,
                .cuGraphDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cuGraphDestroy), "cuGraphDestroy") catch return error.CudaSymbolMissing,
                .cuGetErrorName = lookup(&lib, @TypeOf(@as(Table, undefined).cuGetErrorName), "cuGetErrorName") catch return error.CudaSymbolMissing,
                .cuGetErrorString = lookup(&lib, @TypeOf(@as(Table, undefined).cuGetErrorString), "cuGetErrorString") catch return error.CudaSymbolMissing,
            },
        };
    }

    pub fn supportsPageableWeightAddresses(self: *const CudaDriver, device: CUdevice) bool {
        if (@import("builtin").os.tag != .linux) return false;
        const attribute = self.fns.cuDeviceGetAttribute orelse return false;
        for ([_]c_int{ 41, 88, 100 }) |kind| {
            var supported: c_int = 0;
            if (attribute(&supported, kind, device) != CUDA_SUCCESS or supported == 0) return false;
        }
        return true;
    }

    /// Match the native device without retaining a primary context during
    /// managed model preflight. Unsupported drivers use the upload plan.
    pub fn defaultSupportsMappedBf16Banks(self: *const CudaDriver) bool {
        if (self.fns.cuInit(0) != CUDA_SUCCESS) return false;
        var device: CUdevice = 0;
        if (self.fns.cuDeviceGet(&device, 0) != CUDA_SUCCESS) return false;
        const attribute = self.fns.cuDeviceGetAttribute orelse return false;
        var major: c_int = 0;
        var minor: c_int = 0;
        return attribute(&major, 75, device) == CUDA_SUCCESS and major == 12 and
            attribute(&minor, 76, device) == CUDA_SUCCESS and minor == 1 and self.supportsPageableWeightAddresses(device);
    }

    /// Compute capability of the device CudaContext.initDefault selects,
    /// without creating a context. Null when the driver cannot report it.
    pub fn defaultComputeCapability(self: *const CudaDriver) ?struct { major: i32, minor: i32 } {
        if (self.fns.cuInit(0) != CUDA_SUCCESS) return null;
        var device: CUdevice = 0;
        if (self.fns.cuDeviceGet(&device, 0) != CUDA_SUCCESS) return null;
        const attribute = self.fns.cuDeviceGetAttribute orelse return null;
        var major: c_int = 0;
        var minor: c_int = 0;
        if (attribute(&major, 75, device) != CUDA_SUCCESS or attribute(&minor, 76, device) != CUDA_SUCCESS) return null;
        return .{ .major = major, .minor = minor };
    }

    /// Capacity of the device selected by CudaContext.initDefault. No context
    /// is created and no caller thread context is changed.
    pub fn defaultDeviceMemory(self: *const CudaDriver) Error!struct { total_bytes: usize, unified: bool } {
        const initialized = self.fns.cuInit(0);
        if (initialized == CUDA_ERROR_NO_DEVICE) return error.NoCudaDevices;
        try self.check(initialized);
        var device: CUdevice = 0;
        try self.check(self.fns.cuDeviceGet(&device, 0));
        var bytes: usize = 0;
        const total = self.fns.cuDeviceTotalMem orelse return error.CudaSymbolMissing;
        try self.check(total(&bytes, device));
        if (bytes == 0) return error.InvalidCudaState;
        var integrated: c_int = 0;
        const attribute = self.fns.cuDeviceGetAttribute orelse return error.CudaSymbolMissing;
        try self.check(attribute(&integrated, 18, device)); // CU_DEVICE_ATTRIBUTE_INTEGRATED
        return .{ .total_bytes = bytes, .unified = integrated != 0 };
    }

    pub fn deinit(self: *CudaDriver) void {
        self.lib.close();
    }

    pub fn check(self: *const CudaDriver, result: CUresult) Error!void {
        if (result != CUDA_SUCCESS) {
            std.log.err("CUDA driver call failed: {s} ({s})", .{ self.errorName(result), self.errorString(result) });
            return error.CudaDriverError;
        }
    }

    pub fn errorName(self: *const CudaDriver, result: CUresult) []const u8 {
        var raw: ?[*:0]const u8 = null;
        if (self.fns.cuGetErrorName(result, &raw) == CUDA_SUCCESS) {
            if (raw) |ptr| return std.mem.span(ptr);
        }
        return "CUDA_ERROR_UNKNOWN";
    }

    pub fn errorString(self: *const CudaDriver, result: CUresult) []const u8 {
        var raw: ?[*:0]const u8 = null;
        if (self.fns.cuGetErrorString(result, &raw) == CUDA_SUCCESS) {
            if (raw) |ptr| return std.mem.span(ptr);
        }
        return "";
    }
};

fn lookup(lib: *std.DynLib, comptime T: type, name: [:0]const u8) Error!T {
    return lib.lookup(T, name) orelse error.CudaSymbolMissing;
}

fn lookupOptional(lib: *std.DynLib, comptime T: type, name: [:0]const u8) ?T {
    return lib.lookup(T, name);
}

// Some CUDA 12 drivers expose the unversioned dlsym entry with the legacy
// four-argument ABI. Prefer the explicit three-argument symbol we bind here.
fn lookupGraphExecUpdate(lib: *std.DynLib) ?CUgraphExecUpdateFn {
    return lookupOptional(lib, CUgraphExecUpdateFn, "cuGraphExecUpdate_v2") orelse
        lookupOptional(lib, CUgraphExecUpdateFn, "cuGraphExecUpdate");
}

test "cuda driver unavailable probe does not crash" {
    var driver = CudaDriver.open() catch |err| {
        try std.testing.expect(err == error.CudaUnavailable or err == error.CudaSymbolMissing);
        return;
    };
    defer driver.deinit();
}

test "CUDA driver function handles preserve pointer ABI without erasing identity" {
    try std.testing.expectEqual(@sizeOf(?*anyopaque), @sizeOf(CUfunction));
    try std.testing.expectEqual(@alignOf(?*anyopaque), @alignOf(CUfunction));
    try std.testing.expect(CUfunction != CUmodule);
    try std.testing.expect(CUfunction != ?*anyopaque);
}

pub const CUDA_ERROR_NOT_READY: CUresult = 600;
