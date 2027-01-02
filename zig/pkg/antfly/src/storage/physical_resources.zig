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
const memory_budget = @import("memory_budget.zig");
const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;
const hbc_mod = @import("antfly_local_sources").storage_hbc_adapter;
const resource_manager_mod = @import("antfly_local_sources").storage_resource_manager;

/// Process-wide physical resources shared by every resident storage owner.
/// This deliberately excludes API read/write/status caches so the compiled
/// storage ABI can reuse admission and decoded-index state without pulling
/// control-plane cache composition into its public CAPI artifact.
pub const PhysicalStorageResources = struct {
    alloc: std.mem.Allocator,
    resource_manager: resource_manager_mod.ResourceManager,
    lsm_cache: lsm_backend.Cache,
    hbc_cache: hbc_mod.Cache,

    pub fn init(alloc: std.mem.Allocator) PhysicalStorageResources {
        return initFallible(alloc) catch @panic("OOM");
    }

    pub fn initFallible(alloc: std.mem.Allocator) std.mem.Allocator.Error!PhysicalStorageResources {
        return initWithBudgets(alloc, memory_budget.smartResourceBudgets(0));
    }

    pub fn initWithBudgets(alloc: std.mem.Allocator, budgets: memory_budget.SmartResourceBudgets) std.mem.Allocator.Error!PhysicalStorageResources {
        return initWithCacheAllocator(alloc, alloc, budgets);
    }

    /// Cache values, shards and eviction state must use the same allocator.
    /// Both allocator contexts must outlive deinit, including all cache pins.
    pub fn initWithCacheAllocator(alloc: std.mem.Allocator, cache_alloc: std.mem.Allocator, budgets: memory_budget.SmartResourceBudgets) std.mem.Allocator.Error!PhysicalStorageResources {
        return .{
            .alloc = alloc,
            .resource_manager = resource_manager_mod.ResourceManager.init(budgets.options),
            .lsm_cache = try lsm_backend.Cache.initFallible(cache_alloc, budgets.lsm_cache_budget_bytes),
            .hbc_cache = hbc_mod.Cache.init(alloc),
        };
    }

    /// Call after the resources reach their final stable address.
    pub fn attachResourceManager(self: *PhysicalStorageResources) void {
        self.lsm_cache.attachResourceManager(&self.resource_manager);
        self.hbc_cache.attachResourceManager(&self.resource_manager);
    }

    pub fn deinit(self: *PhysicalStorageResources) void {
        self.hbc_cache.deinit();
        self.lsm_cache.deinit();
        self.resource_manager.deinit(self.alloc);
        self.* = undefined;
    }
};
