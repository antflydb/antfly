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

//! Target-owned descriptor execution and storage hooks. A backend installs
//! its own table as a unit; deriving other compute operations from a native
//! table never inherits native tensor casts into a device implementation.
const ops = @import("ops.zig");
const CT = @import("../graph/backend_contracts.zig").CT;
const kernel_descriptor = @import("kernel_descriptor.zig");
const physical_storage = @import("physical_storage.zig");
/// Optional complete project-payload proof, with a full-table veto before any
/// concrete context/tensor callback. Does not bound driver-private memory.
pub const OwnedPayloadServices = struct {
    frameDecline: ?*const fn (*const @import("../execution/physical_buffers.zig").Pool, ops.ComputeBackend, *const @import("ml").graph.Graph) ?@import("../execution/owned_coverage.zig").Reason = null,
    accepts: *const fn (*const anyopaque) bool,
    available: *const fn (*anyopaque) bool,
    input: *const fn (*anyopaque, @import("../execution/kernel_route.zig").Binding, @import("ml").graph.Shape) anyerror!bool,
    route: *const fn (*anyopaque, *const @import("../execution/kernel_route.zig").Owned) bool,
    region: ?*const fn (*anyopaque, *const @import("../execution/region_route.zig").Owned) bool = null,
};
/// Target-owned preparation of the original unfused F32 dense decoder.
/// All queries are metadata-only. Projection application writes only the
/// caller's already admitted ordinary cache destination; it creates no slot
/// authority or physical-storage credit.
pub const ProjectionMode = enum { query, apply };
/// Receiver-owned, append-only cache banks. The decoder has already matched
/// the position to its committed prefix and reserved both banks.
pub const QkvCacheRow = struct {
    keys: CT,
    values: CT,
    position: usize,
    capacity: usize,
};
/// Assigned decoder operations. The implementation proves the active layout,
/// backing identity and stream lifetime before accepting an operand.
pub const DecoderWorkspace = struct {
    const geometry = @import("kernel_geometry.zig").DecoderWorkspace;
    pub const AttentionProjection = geometry.AttentionProjection;
    pub const RecurrentProjection = geometry.RecurrentProjection;
    pub const NormWeight = geometry.NormWeight;
    pub const InputProjection = union(enum) { attention: AttentionProjection, recurrent: RecurrentProjection };
    pub const Residual = enum { attention, layer_output };

    adjustNormWeight: *const fn (cb: *const ops.ComputeBackend, weight: CT, dim: usize, offset: f32, kind: NormWeight) anyerror!?CT,
    finalNorm: *const fn (cb: *const ops.ComputeBackend, input: CT, weight: CT, dim: usize, eps: f32) anyerror!?CT,
    splitQueryGate: *const fn (cb: *const ops.ComputeBackend, input: CT, rows: usize, heads: usize, dim: usize) anyerror!?[2]CT,
    applyAttentionGate: *const fn (cb: *const ops.ComputeBackend, attention: CT, gate: CT, activated: bool) anyerror!bool,
    inputProjection: *const fn (cb: *const ops.ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize, kind: InputProjection) anyerror!?CT,
    attentionProjection: *const fn (cb: *const ops.ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!?CT,
    residual: *const fn (cb: *const ops.ComputeBackend, a: CT, b: CT, kind: Residual) anyerror!?CT,
    layerNorm: *const fn (cb: *const ops.ComputeBackend, input: CT, weight: CT, dim: usize, eps: f32) anyerror!?CT,
    packedAttentionOutput: *const fn (cb: *const ops.ComputeBackend, rows: usize, width: usize) anyerror!?CT,
    packedAttentionInto: *const fn (cb: *const ops.ComputeBackend, q: CT, k: CT, v: CT, attention: ops.AttentionContext, heads: usize, kv_heads: usize, dim: usize, parent: CT, row_offset: usize) anyerror!bool,
};
pub const DenseDecoderServices = struct {
    available: *const fn (*anyopaque) bool,
    weight_access: enum { shared, acquired } = .shared,
    heldWeightF32: *const fn (*anyopaque, *const anyopaque, CT, ?[]const u8) anyerror!@import("../execution/storage_ownership.zig").Plane,
    hasPackedQkv: ?*const fn (*anyopaque, [3]usize, usize) anyerror!bool = null,
    prepareEmbeddingF32: ?*const fn (*anyopaque, *const anyopaque, CT) anyerror!bool = null,
    projectionInto: *const fn (*anyopaque, *const kernel_descriptor.Descriptor, []const CT, CT, ProjectionMode) anyerror!bool,
    /// Optional query storage is borrowed, or null to allocate just the query.
    /// K/V are written directly into the specified row of the cache banks.
    projectionQkvCacheRow: ?*const fn (*anyopaque, *const ops.DecoderRuntimeApplyLinearQkvRequest, QkvCacheRow, ?CT) anyerror!?CT = null,
};
/// A receiver advertises the memory it can publish and how to initialize
/// it before the first view escapes. Peer compatibility is context-specific.
pub const StageStorage = struct {
    domain: enum { host, device },
    /// Cross-context borrowing requires both complete tables to attest the
    /// same tensor representation. Device peers normally require a copy.
    shared_representation: ?*const fn (*const ops.ComputeBackend.VTable) bool = null,
    upload_usage: physical_storage.Usage = .ordinary,
    /// Initialize a fresh receiver allocation in logical order. Zero staging
    /// bytes selects directly mapped storage. The provider retires all reads
    /// and uploads using temporary host memory before returning.
    gather: ?struct {
        staging_limit_bytes: usize = 0,
        fill: *const fn (*physical_storage.Lease, *const ops.ComputeBackend, CT, usize, ?@import("../execution_control.zig").InferenceExecutionControl) anyerror!bool,
    } = null,
    peer: ?struct {
        /// A null value checks the provider pair before encoder execution.
        /// The published value permits a metadata-only layout check.
        accepts: *const fn (*const ops.ComputeBackend, *const ops.ComputeBackend, ?CT) bool,
        copy: *const fn (*const ops.ComputeBackend, *const ops.ComputeBackend, CT, CT) anyerror!bool,
    } = null,

    pub fn forBackend(backend: *const ops.ComputeBackend) ?*const StageStorage {
        const kernels = backend.vtable.kernels orelse return null;
        if ((kernels.implementation_table == null and kernels.acceptsImplementation == null) or !kernels.accepts(backend.vtable)) return null;
        return kernels.stage_storage;
    }

    pub fn compatible(source: *const ops.ComputeBackend, receiver: *const ops.ComputeBackend) bool {
        if (source.ptr == receiver.ptr and source.vtable == receiver.vtable) return true;
        const producer = forBackend(source) orelse return false;
        const target = forBackend(receiver) orelse return false;
        const accepts = producer.shared_representation orelse return false;
        return accepts == target.shared_representation and accepts(source.vtable) and accepts(receiver.vtable);
    }
};

/// Model-owned auxiliary weights are borrowed only through the request's
/// admitted mapping. Providers validate the concrete model and lease.
pub const AuxiliaryWeights = struct {
    pub const Store = @import("../models/tensor_store.zig").GgufStore;
    pub const Admission = struct {
        lease: *const @import("../runtime/tier/memory.zig").AdmissionLease,
        mapped_bytes: usize,
    };
    acceptsMapping: *const fn (*const ops.ComputeBackend, *const Store, Admission) bool,
    borrow: *const fn (*const ops.ComputeBackend, *const Store, []const u8) anyerror!?CT,
};

pub const VTable = struct {
    /// Canonical full compute-table identity. Copying ordinary math callbacks
    /// does not silently inherit an equivalent native physical program.
    pub fn accepts(self: *const VTable, table: *const anyopaque) bool {
        if (self.implementation_table == table) return true;
        if (self.acceptsImplementation) |accept| return accept(table);
        return self.implementation_table == null;
    }
    implementation_table: ?*const anyopaque = null,
    stage_storage: ?*const StageStorage = null,
    auxiliary_weights: ?*const AuxiliaryWeights = null,
    ownedPayloadServices: ?*const OwnedPayloadServices = null,
    decoderWorkspace: ?*const DecoderWorkspace = null,
    denseDecoder: ?*const DenseDecoderServices = null,
    /// Known canonical ownership facades may change only lifetime callbacks.
    /// This allowlist never accepts arbitrary copies of a math table.
    acceptsImplementation: ?*const fn (*const anyopaque) bool = null,

    /// Dense F32 reshapes create only retained metadata views on this target.
    physicalReplayReshapeViews: bool = false,
    /// Synchronous, metadata-only F32 aliases. No payload conversion or allocation.
    createMetadataAlias: ?*const fn (*anyopaque, CT, *const @import("../execution/metadata_alias.zig").Request) anyerror!?CT = null,
    /// Cold metadata-only target selection. Dynamic cold/readiness cases return
    /// an owned zero-item dependency; null is statically unsupported.
    regionPolicyKey: ?*const fn (*anyopaque) anyerror!?u64 = null,
    /// Backend-owned, metadata-only operation proof. Unsupported/foreign or
    /// capture scopes return null; a frontend must never mint ordinary mode.
    /// Target regions whose assigned resources need no ambient mutable mode.
    /// They retain the ordinary frame's exclusion and completion protocol.
    regionRoutesInOrdinaryFrame: bool = false,
    claimRegionExecutionProfile: ?*const fn (*anyopaque, @import("../execution/region_execution_profile.zig").Request) anyerror!?@import("../execution/region_execution_profile.zig").Claim = null,
    prepareRegionRoutes: ?*const fn (*anyopaque, @import("../execution/region_route.zig").Prepare) anyerror!?@import("../execution/region_route.zig").OwnedList = null,
    /// Optional metadata-only registration of retained input storage owners.
    /// The caller holds this exact tensor/backend borrow for the whole scope.
    registerTensorOwnershipObservation: ?*const fn (*anyopaque, CT) void = null,
    /// Borrow the current frame's stable storage table. Entries may be filled
    /// during warmup; capture retains their leases before recording addresses.
    physicalExecutionScope: ?*const fn (ctx: *anyopaque, storages: ?[]const ?*physical_storage.Lease) anyerror!void = null,
    physicalExecutionScopeWithCleanup: ?*const fn (ctx: *anyopaque, scope: physical_storage.ExecutionScope) anyerror!void = null,
    /// Canonical typed physical allocation policy, accepted as part of this
    /// complete backend table before any context callback is invoked.
    physical_storage_policy: ?*const physical_storage.Policy = null,
    /// Authoritative cold backing/plane ownership. Visitors allocate nothing
    /// in the provider; aliases resolve full canonical owners and exact quota.
    storageOwnership: ?*const fn (ctx: *anyopaque, tensor: CT, visitor: @import("../execution/storage_ownership.zig").Visitor) anyerror!@import("../execution/storage_ownership.zig").Coverage = null,
    /// Compatibility for external/custom implementations. Normal backends use
    /// storageOwnership; this field does not authorize quota or alias credit.
    physicalStorageBytes: ?*const fn (ctx: *anyopaque, tensor: CT) ?usize = null,
    physicalTensorView: ?*const fn (ctx: *anyopaque, request: physical_storage.View) anyerror!?CT = null,
    /// Optional private-frame metadata reuse. The view must remain semantically
    /// immutable and uniquely referenced; actual external references still block
    /// warm credit even when they share this same CT header/Lease pin.
    hostInputViewExclusive: ?*const fn (*anyopaque, CT) bool = null,
    hostInputRequirements: ?*const fn (*anyopaque, @import("ml").graph.Shape) anyerror!?@import("../execution/host_ingress.zig").Requirements = null,
    createHostInput: ?*const fn (*anyopaque, @import("../execution/host_ingress.zig").Create) anyerror!?@import("../execution/host_ingress.zig").Upload = null,
    /// Exact optional host staging and synchronous initialization, before literal
    /// publication. Null retains the original compatibility workspace floor.
    physicalLiteralInitializer: ?*const fn (*anyopaque, @import("ml").graph.DType, usize) anyerror!?physical_storage.LiteralInitializer = null,
    validatePhysicalIndexInput: ?*const fn (ctx: *anyopaque, source: CT, extent: usize) anyerror!void = null,
    copyPhysicalIndexInput: ?*const fn (ctx: *anyopaque, destination: CT, source: CT) anyerror!void = null,
    copyPhysicalInput: ?*const fn (ctx: *anyopaque, destination: CT, source: CT) anyerror!void = null,
    createPhysicalReplay: ?*const fn (ctx: *anyopaque) anyerror!?physical_storage.Replay = null,
    physicalReplayTensorSupported: ?*const fn (ctx: *anyopaque, tensor: CT) bool = null,
    /// Prove an immutable binding's actual retained physical root and layout.
    /// This grants replay lifetime only, never complete-payload/quota credit.
    physicalReplayImmutableSupported: ?*const fn (ctx: *anyopaque, tensor: CT, logical: @import("ml").graph.Shape) anyerror!bool = null,
    physicalReplayKernelSupported: ?*const fn (ctx: *anyopaque, descriptor: *const kernel_descriptor.Descriptor) bool = null,
    /// Static backend legality. A true result still requires tensor/layout
    /// binding validation before dispatch; it is not a replacement proof.
    assignedKernelSupported: ?*const fn (ctx: *anyopaque, descriptor: *const kernel_descriptor.Descriptor) bool = null,
    /// Cold output-layout promise for an otherwise inferred metadata view.
    /// True means this exact operation materializes a dense result on this
    /// implementation. It does not establish input readiness or alias legality.
    materializesOutput: ?*const fn (ctx: *anyopaque, descriptor: *const kernel_descriptor.Descriptor) bool = null,
    /// Explicit descriptor-only counterpart of materializesOutput. This owns
    /// no provider/context/environment policy. An immutable graph/layout owner
    /// may bind its exact canonical implementation identity once; ordinary or
    /// mutable graphs still use the full current output-layout validation.
    materializesOutputDescriptorOnly: ?*const fn (descriptor: *const kernel_descriptor.Descriptor) bool = null,
    assignedKernelAuxiliaries: ?*const fn (ctx: *anyopaque, descriptor: *const kernel_descriptor.Descriptor) anyerror!kernel_descriptor.AuxiliaryRequirements = null,
    assignedKernelWorkspace: ?*const fn (ctx: *anyopaque, descriptor: *const kernel_descriptor.Descriptor) anyerror!kernel_descriptor.WorkspaceRequirement = null,
    prepareKernelRoute: ?*const fn (*anyopaque, @import("../execution/kernel_route.zig").Prepare) anyerror!?@import("../execution/kernel_route.zig").Owned = null,
    runAssignedKernel: ?*const fn (ctx: *anyopaque, request: kernel_descriptor.Invocation) anyerror!bool = null,
    createPhysicalCompletion: ?*const fn (ctx: *anyopaque) anyerror!physical_storage.Completion = null,
    /// Read a whole F32 tensor (null) or an element range into caller storage.
    /// False leaves the slice untouched.
    readFloat32Into: ?*const fn (ctx: *anyopaque, tensor: CT, offset: ?usize, output: []f32) anyerror!bool = null,
    /// Metadata-only gate for borrowing shared literals in this invocation.
    /// Metal declines foreign active frames whose quota lifetime is unowned.
    physicalLiteralBindingSupported: ?*const fn (ctx: *anyopaque) bool = null,
    writePhysicalIntegerLiteral: ?*const fn (ctx: *anyopaque, output: CT, input: []const u8) anyerror!void = null,
    writePhysicalFloat32: ?*const fn (ctx: *anyopaque, output: CT, input: []const f32) anyerror!void = null,
    retainImmutableTensor: ?*const fn (ctx: *anyopaque, tensor: CT) anyerror!?CT = null,
    /// Whole provider-owned output that can outlive its publishing invocation.
    standaloneOutputBytes: ?*const fn (ctx: *anyopaque, tensor: CT) ?usize = null,

    /// Pack unrelated columns in one submission. False declines before
    /// submission. Callers keep every referenced tensor through completion.
    gatherDeviceColumns: ?*const fn (ctx: *anyopaque, columns: []const DeviceRowColumn) anyerror!bool = null,
    /// Borrow the exact physical bank kept alive by retainImmutableTensor.
    /// A live view prevents the frame from reusing this bank.
    pooledOutputStorage: ?*const fn (ctx: *anyopaque, tensor: CT) ?*const physical_storage.Lease = null,

    pub const DeviceRowColumn = struct {
        output: CT,
        sources: []const CT,
    };
};
