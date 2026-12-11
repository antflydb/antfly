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

//! A tensor store whose names follow a model's naming while its tensors live
//! under another naming, such as NVIDIA's NeMo-named GGUF exports read by an
//! architecture written against the Hugging Face `transformers` names.
//! Lookups translate the model name to the store name; loading is the inner
//! store's own. The store owns the inner store.

const std = @import("std");
const tensor_store = @import("tensor_store.zig");
const weight_source_mod = @import("weight_source.zig");
const gguf_mod = @import("../gguf/root.zig");

const TensorStore = tensor_store.TensorStore;

/// Store name of `name`, written to `buf`, or null when the names agree.
pub const ToStore = *const fn (buf: []u8, name: []const u8) ?[]const u8;

pub const RenamedStore = struct {
    allocator: std.mem.Allocator,
    inner: TensorStore,
    to_store: ToStore,

    const vtable = TensorStore.VTable{
        .visitStorageSpans = @ptrCast(&visitStorageSpans),
        .kind = @ptrCast(&kind),
        .weightSource = @ptrCast(&weightSource),
        .describeTensor = @ptrCast(&describeTensor),
        .describeTensorRange = @ptrCast(&describeTensorRange),
        .loadTensorRef = @ptrCast(&loadTensorRef),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRef),
        .discardTensorFileCache = @ptrCast(&discardTensorFileCache),
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinit),
        .ggufFile = @ptrCast(&ggufFile),
        .deinit = @ptrCast(&deinit),
    };

    /// Takes ownership of `inner`, also on failure.
    pub fn init(allocator: std.mem.Allocator, inner: TensorStore, to_store: ToStore) !TensorStore {
        const self = allocator.create(RenamedStore) catch |err| {
            inner.deinit();
            return err;
        };
        self.* = .{ .allocator = allocator, .inner = inner, .to_store = to_store };
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn translate(self: *RenamedStore, buf: []u8, name: []const u8) []const u8 {
        return self.to_store(buf, name) orelse name;
    }

    fn visitStorageSpans(self: *RenamedStore, visitor: tensor_store.StorageVisitor) !void {
        if (self.inner.vtable.visitStorageSpans) |visit| try visit(self.inner.ptr, visitor);
    }

    fn kind(self: *RenamedStore) tensor_store.StoreKind {
        return self.inner.vtable.kind(self.inner.ptr);
    }

    /// Name-based weight sources would list store names; callers load
    /// through `describeTensor` instead.
    fn weightSource(_: *RenamedStore) !?weight_source_mod.WeightSource {
        return null;
    }

    fn describeTensor(self: *RenamedStore, allocator: std.mem.Allocator, name: []const u8) !tensor_store.LazyTensorRef {
        var buf: [256]u8 = undefined;
        return self.inner.vtable.describeTensor(self.inner.ptr, allocator, self.translate(&buf, name));
    }

    fn describeTensorRange(self: *RenamedStore, allocator: std.mem.Allocator, name: []const u8) !?tensor_store.TensorRangeRef {
        var buf: [256]u8 = undefined;
        return self.inner.vtable.describeTensorRange(self.inner.ptr, allocator, self.translate(&buf, name));
    }

    fn loadTensorRef(self: *RenamedStore, ref: *const tensor_store.LazyTensorRef) !weight_source_mod.LoadedWeight {
        return self.inner.vtable.loadTensorRef(self.inner.ptr, ref);
    }

    fn loadQuantizedStorageRef(self: *RenamedStore, ref: *const tensor_store.LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return self.inner.vtable.loadQuantizedStorageRef(self.inner.ptr, ref);
    }

    fn discardTensorFileCache(self: *RenamedStore, name: []const u8) void {
        var buf: [256]u8 = undefined;
        self.inner.vtable.discardTensorFileCache(self.inner.ptr, self.translate(&buf, name));
    }

    fn preserveFileCacheOnDeinit(self: *RenamedStore) void {
        self.inner.vtable.preserveFileCacheOnDeinit(self.inner.ptr);
    }

    fn ggufFile(self: *RenamedStore) ?*const gguf_mod.format.File {
        return self.inner.vtable.ggufFile(self.inner.ptr);
    }

    fn deinit(self: *RenamedStore) void {
        self.inner.deinit();
        self.allocator.destroy(self);
    }
};
