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

// Process-local, fail-fast inference admission. Requests are never queued
// here; a route that serves its requests in turn polls `tryReserveUnits`
// under its own deadline.
//
// The same Node can serve httpx requests and embedded/direct providers from
// different server worker threads, so admission accounting is synchronized.

const std = @import("std");

fn spinLock(mutex: *std.atomic.Mutex) void {
    while (!mutex.tryLock()) std.atomic.spinLoopHint();
}

pub const InferenceAdmission = struct {
    pub const Stats = struct {
        capacity_requests: usize,
        capacity_units: usize,
        in_flight_units: usize,
        available_units: usize,
        in_flight_requests: usize,
        peak_in_flight_requests: usize,
        rejected_requests_total: u64,
    };

    // Zig 0.16's Io.Mutex requires an Io at each call site. This critical
    // section is only a few integer operations, so the standard spin mutex is
    // the smallest cross-thread primitive that fits both HTTP and direct APIs.
    mutex: std.atomic.Mutex = .unlocked,
    active_requests: usize = 0,
    active_units: usize = 0,
    peak_active_requests: usize = 0,
    rejected_requests_total: u64 = 0,
    max_concurrent_requests: usize,
    capacity: usize,

    pub fn init(capacity: usize) InferenceAdmission {
        return initWithLimits(capacity, capacity);
    }

    pub fn initWithLimits(requests: usize, work_units: usize) InferenceAdmission {
        return .{
            .max_concurrent_requests = requests,
            .capacity = work_units,
        };
    }

    /// Acquire a slot. Returns error.QueueFull if admission is at capacity.
    pub fn acquire(self: *InferenceAdmission) !void {
        try self.acquireUnits(1);
    }

    /// Acquire only the request-count permit. HTTP routing owns this permit so
    /// every executing endpoint is covered before endpoint-specific work-unit
    /// estimation begins.
    pub fn acquireRequestSlot(self: *InferenceAdmission) !void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        if (self.max_concurrent_requests != 0 and self.active_requests >= self.max_concurrent_requests) {
            self.rejected_requests_total +|= 1;
            return error.QueueFull;
        }
        self.active_requests += 1;
        self.peak_active_requests = @max(self.peak_active_requests, self.active_requests);
    }

    pub fn releaseRequestSlot(self: *InferenceAdmission) void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        if (self.active_requests > 0) self.active_requests -= 1;
    }

    /// Reserve weighted work for a request whose request-count permit is
    /// already owned by the HTTP router.
    pub fn reserveUnits(self: *InferenceAdmission, units: usize) !void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        const requested = self.capacityUnits(units);
        if (requested > self.capacity - self.active_units) {
            self.rejected_requests_total +|= 1;
            return error.QueueFull;
        }
        self.active_units += requested;
    }

    /// `reserveUnits` for a caller that waits its turn: a refusal is not a
    /// rejection until the caller gives up and says so (`noteRejection`).
    pub fn tryReserveUnits(self: *InferenceAdmission, units: usize) bool {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        const requested = self.capacityUnits(units);
        if (requested > self.capacity - self.active_units) return false;
        self.active_units += requested;
        return true;
    }

    pub fn noteRejection(self: *InferenceAdmission) void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        self.rejected_requests_total +|= 1;
    }

    pub fn releaseReservedUnits(self: *InferenceAdmission, units: usize) void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        const requested = self.capacityUnits(units);
        if (self.active_units > requested) {
            self.active_units -= requested;
        } else {
            self.active_units = 0;
        }
    }

    /// Acquire weighted capacity units. Single-slot callers should continue using acquire().
    pub fn acquireUnits(self: *InferenceAdmission, units: usize) !void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        const requested = self.capacityUnits(units);
        if (self.max_concurrent_requests != 0 and self.active_requests >= self.max_concurrent_requests) {
            self.rejected_requests_total +|= 1;
            return error.QueueFull;
        }
        if (requested > self.capacity - self.active_units) {
            self.rejected_requests_total +|= 1;
            return error.QueueFull;
        }
        self.active_requests += 1;
        self.peak_active_requests = @max(self.peak_active_requests, self.active_requests);
        self.active_units += requested;
    }

    /// Grow an admitted request after bounded preflight reveals its real work.
    /// The resize is atomic so concurrent requests cannot overbook capacity.
    pub fn growUnits(self: *InferenceAdmission, current_units: usize, target_units: usize) !void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        const additional = self.incrementalUnits(current_units, target_units);
        if (additional == 0) return;
        if (additional > self.capacity - self.active_units) {
            self.rejected_requests_total +|= 1;
            return error.QueueFull;
        }
        self.active_units += additional;
    }

    /// Release a slot after request completes.
    pub fn release(self: *InferenceAdmission) void {
        self.releaseUnits(1);
    }

    pub fn releaseUnits(self: *InferenceAdmission, units: usize) void {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        const requested = self.capacityUnits(units);
        if (self.active_requests > 0) self.active_requests -= 1;
        if (self.active_units > requested) {
            self.active_units -= requested;
        } else {
            self.active_units = 0;
        }
    }

    pub fn capacityUnits(self: *const InferenceAdmission, units: usize) usize {
        // A zero limit is the documented escape hatch for unlimited
        // admission. Requests then consume zero accounting units.
        return @min(@max(units, 1), self.capacity);
    }

    /// The exact weighted charge added by a growth operation, after capacity
    /// clamping. A temporary growth owner can release only this increment.
    pub fn incrementalUnits(self: *const InferenceAdmission, current_units: usize, target_units: usize) usize {
        return self.capacityUnits(target_units) -| self.capacityUnits(current_units);
    }

    /// Units requested by the caller before the configured capacity clamps
    /// accounting. Rejection telemetry uses this value so oversized requests
    /// do not appear smaller than they were.
    pub fn requestedUnits(_: *const InferenceAdmission, units: usize) usize {
        return @max(units, 1);
    }

    pub fn inFlightUnits(self: *InferenceAdmission) usize {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        return self.active_units;
    }

    pub fn inFlightRequests(self: *InferenceAdmission) usize {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        return self.active_requests;
    }

    pub fn availableUnits(self: *InferenceAdmission) usize {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        return self.capacity - self.active_units;
    }

    /// Return a coherent snapshot for metrics and diagnostics.
    pub fn stats(self: *InferenceAdmission) Stats {
        spinLock(&self.mutex);
        defer self.mutex.unlock();
        return .{
            .capacity_requests = self.max_concurrent_requests,
            .capacity_units = self.capacity,
            .in_flight_units = self.active_units,
            .available_units = self.capacity - self.active_units,
            .in_flight_requests = self.active_requests,
            .peak_in_flight_requests = self.peak_active_requests,
            .rejected_requests_total = self.rejected_requests_total,
        };
    }
};

test "a waiting reservation is refused without a rejection until capacity returns" {
    var q = InferenceAdmission.initWithLimits(4, 3);
    try q.reserveUnits(2);
    try std.testing.expect(!q.tryReserveUnits(2));
    try std.testing.expect(!q.tryReserveUnits(2));
    try std.testing.expectEqual(@as(u64, 0), q.stats().rejected_requests_total);
    try std.testing.expectEqual(@as(usize, 2), q.inFlightUnits());
    q.releaseReservedUnits(2);
    try std.testing.expect(q.tryReserveUnits(2));
    try std.testing.expectEqual(@as(usize, 2), q.inFlightUnits());
    q.noteRejection();
    try std.testing.expectEqual(@as(u64, 1), q.stats().rejected_requests_total);
}

test "inference admission basic" {
    var q = InferenceAdmission.init(2);

    try q.acquire();
    try std.testing.expectEqual(@as(usize, 1), q.inFlightUnits());

    try q.acquire();
    try std.testing.expectEqual(@as(usize, 2), q.inFlightUnits());

    // Should be full
    try std.testing.expectError(error.QueueFull, q.acquire());

    q.release();
    try std.testing.expectEqual(@as(usize, 1), q.inFlightUnits());

    // Can acquire again
    try q.acquire();
    try std.testing.expectEqual(@as(usize, 2), q.inFlightUnits());
}

test "inference admission weighted capacity" {
    var q = InferenceAdmission.init(4);

    try q.acquireUnits(3);
    try std.testing.expectEqual(@as(usize, 3), q.inFlightUnits());
    try std.testing.expectEqual(@as(usize, 1), q.inFlightRequests());

    try std.testing.expectError(error.QueueFull, q.acquireUnits(2));

    try q.acquire();
    try std.testing.expectEqual(@as(usize, 4), q.inFlightUnits());
    try std.testing.expectEqual(@as(usize, 2), q.inFlightRequests());

    q.releaseUnits(3);
    try std.testing.expectEqual(@as(usize, 1), q.inFlightUnits());
    try std.testing.expectEqual(@as(usize, 1), q.inFlightRequests());
    try std.testing.expectEqual(@as(usize, 3), q.availableUnits());
    try std.testing.expectEqual(@as(usize, 4), q.capacityUnits(100));
    try std.testing.expectEqual(@as(usize, 1), q.capacityUnits(0));
    try std.testing.expectEqual(InferenceAdmission.Stats{
        .capacity_requests = 4,
        .capacity_units = 4,
        .in_flight_units = 1,
        .available_units = 3,
        .in_flight_requests = 1,
        .peak_in_flight_requests = 2,
        .rejected_requests_total = 1,
    }, q.stats());
}

test "inference admission grows weighted capacity atomically" {
    var q = InferenceAdmission.init(8);
    try q.acquireUnits(2);
    try q.acquireUnits(3);

    try q.growUnits(2, 5);
    try std.testing.expectEqual(@as(usize, 8), q.inFlightUnits());
    try std.testing.expectError(error.QueueFull, q.growUnits(3, 4));
    try std.testing.expectEqual(@as(usize, 8), q.inFlightUnits());

    q.releaseUnits(5);
    q.releaseUnits(3);
    try std.testing.expectEqual(@as(usize, 0), q.inFlightUnits());
}

test "inference admission zero limit is unlimited" {
    var q = InferenceAdmission.init(0);

    try q.acquireUnits(std.math.maxInt(usize));
    try q.acquire();
    try std.testing.expectEqual(@as(usize, 2), q.inFlightRequests());
    try std.testing.expectEqual(@as(usize, 0), q.inFlightUnits());
    try std.testing.expectEqual(@as(usize, 0), q.availableUnits());

    q.releaseUnits(std.math.maxInt(usize));
    q.release();
    try std.testing.expectEqual(@as(usize, 0), q.inFlightRequests());
}

test "inference admission separates routed request and weighted work permits" {
    var q = InferenceAdmission.init(2);

    try q.acquireRequestSlot();
    try q.reserveUnits(2);
    try std.testing.expectEqual(@as(usize, 1), q.inFlightRequests());
    try std.testing.expectEqual(@as(usize, 2), q.inFlightUnits());
    try std.testing.expectError(error.QueueFull, q.reserveUnits(1));

    q.releaseReservedUnits(2);
    q.releaseRequestSlot();
    try std.testing.expectEqual(@as(usize, 0), q.inFlightRequests());
    try std.testing.expectEqual(@as(usize, 0), q.inFlightUnits());
}

test "inference admission synchronizes embedded and HTTP callers" {
    const Worker = struct {
        fn run(q: *InferenceAdmission) void {
            for (0..2_000) |_| {
                q.acquire() catch unreachable;
                q.release();
            }
        }
    };

    var q = InferenceAdmission.init(4);
    var threads: [4]std.Io.Future(void) = undefined;
    var started_tasks: usize = 0;
    defer {
        for (threads[0..started_tasks]) |*task| task.await(std.testing.io);
    }
    for (&threads) |*thread| {
        thread.* = try std.testing.io.concurrent(Worker.run, .{&q});
        started_tasks += 1;
    }
    for (&threads) |*thread| thread.await(std.testing.io);

    try std.testing.expectEqual(@as(usize, 0), q.inFlightRequests());
    try std.testing.expectEqual(@as(usize, 0), q.inFlightUnits());
}

test "independent request and weighted work limits retain one request with eight units" {
    var admission = InferenceAdmission.initWithLimits(1, 8);
    try admission.acquireRequestSlot();
    defer admission.releaseRequestSlot();
    try admission.reserveUnits(5);
    defer admission.releaseReservedUnits(5);
    try std.testing.expectError(error.QueueFull, admission.acquireRequestSlot());
    try std.testing.expectEqual(@as(usize, 5), admission.inFlightUnits());
}

test "temporary dispatch growth releases only its incremental charge" {
    var controller = InferenceAdmission.init(8);
    try controller.reserveUnits(2);
    try controller.growUnits(2, 30);
    try std.testing.expectError(error.QueueFull, controller.reserveUnits(2));
    controller.releaseReservedUnits(controller.incrementalUnits(2, 30));
    try std.testing.expectEqual(@as(usize, 2), controller.inFlightUnits());
    try controller.reserveUnits(2);
    try controller.growUnits(2, 5);
    controller.releaseReservedUnits(controller.incrementalUnits(2, 5));
    try std.testing.expectEqual(@as(usize, 4), controller.inFlightUnits());
}
