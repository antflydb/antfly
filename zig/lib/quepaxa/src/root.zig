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

//! Fixed-membership, single-slot QuePaxa (Tennage et al., algorithms 3–4).
//! A voter index denotes the same physical replica throughout a configuration.
//! Callers serialize operations for each local slot and authenticate the sender.
const std = @import("std");

pub const membership = @import("membership.zig");
pub const wire = @import("wire.zig");
pub const testing = @import("testing.zig");
pub const ReplicaLog = @import("replica_log.zig").ReplicaLog;
pub const WalStore = @import("wal_store.zig").WalStore;
pub const WalCapacityFailure = @import("wal_store.zig").CapacityFailure;
pub const BackupCommand = @import("backup.zig").Command;

/// A host-issued write identity. The host authenticates externally supplied
/// keys before handing them to an ordered shard.
pub const WindowedKey = struct {
    group: u64,
    incarnation: [32]u8,
    request: u128,

    pub fn requireScope(self: WindowedKey, group: u64, incarnation: ?[32]u8) !void {
        if (self.group != group or !std.meta.eql(incarnation, @as(?[32]u8, self.incarnation)))
            return error.WrongRequestScope;
    }
};

pub fn commandDigest(request: u128, data: []const u8) u256 {
    var id: [16]u8 = undefined;
    std.mem.writeInt(u128, &id, request, .little);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(&id);
    hash.update(data);
    var result: [32]u8 = undefined;
    hash.final(&result);
    return std.mem.readInt(u256, &result, .big);
}

pub fn slotBoundCommandDigest(request: u128, data: []const u8) u256 {
    return scopedCommandDigest("QuePaxa slot-bound command v1", request, data);
}

pub fn windowedCommandDigest(request: u128, data: []const u8) u256 {
    return scopedCommandDigest("QuePaxa windowed command v1", request, data);
}

fn scopedCommandDigest(domain: []const u8, request: u128, data: []const u8) u256 {
    var identity: [16]u8 = undefined;
    std.mem.writeInt(u128, &identity, request, .little);
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update(domain);
    hash.update(&identity);
    hash.update(data);
    var output: [32]u8 = undefined;
    hash.final(&output);
    return std.mem.readInt(u256, &output, .big);
}

pub const SlotId = struct {
    group: u64,
    configuration: u64,
    index: u64,
};

/// Value is an unsigned identifier with a stable total order, e.g. a batch
/// digest. The host must retain the referenced payload before voting for it.
pub fn Slot(comptime Value: type, comptime voters: usize) type {
    if (voters == 0 or voters > 255) @compileError("expected 1 to 255 voters");
    if (@typeInfo(Value) != .int or @typeInfo(Value).int.signedness != .unsigned)
        @compileError("expected an unsigned value identifier");
    return struct {
        const high = std.math.maxInt(u32);
        const quorum = voters / 2 + 1;
        // Membership is ordered and immutable for the configuration. Every
        // replica derives the same fast proposer even across restarts.
        pub const preferred_voter: u8 = 0;
        pub const Proposal = struct {
            priority: u32 = 0,
            author: u8 = 0,
            value: Value = 0,

            fn best(a: Proposal, b: Proposal) Proposal {
                if (a.priority != b.priority) return if (a.priority > b.priority) a else b;
                if (a.author != b.author) return if (a.author > b.author) a else b;
                return if (a.value > b.value) a else b;
            }

            fn valid(p: Proposal) bool {
                return p.priority != 0 and p.author < voters and (p.priority != high or p.author == preferred_voter);
            }
        };
        pub const Request = struct { slot: SlotId, step: u64, proposal: Proposal };
        pub const Reply = struct { slot: SlotId, request_step: u64, submitted: Proposal, step: u64, first: Proposal, previous: Proposal };

        pub const Recorder = struct {
            step: u64 = 0,
            first: Proposal = .{},
            current: Proposal = .{},
            previous: Proposal = .{},

            pub fn after(before: Recorder, req: Request) !Recorder {
                if (req.step < 4 or !req.proposal.valid()) return error.InvalidRequest;
                var next = before;
                if (req.step > before.step) {
                    next.previous = if (req.step - before.step == 1) before.current else .{};
                    next.step = req.step;
                    next.first = req.proposal;
                    next.current = req.proposal;
                } else if (req.step == before.step) {
                    next.current = before.current.best(req.proposal);
                }
                return next;
            }

            /// A successful store.save durably installs this transition before
            /// the reply escapes. After ambiguous I/O, storage must fail closed
            /// until it has recovered its authoritative state.
            pub fn record(slot: SlotId, req: Request, store: anytype) !Reply {
                if (!std.meta.eql(slot, req.slot)) return error.WrongSlot;
                const before: Recorder = try store.load(slot);
                const next = try before.after(req);
                if (!std.meta.eql(next, before)) try store.save(slot, before, req);
                return next.replyFor(req);
            }

            pub fn replyFor(self: Recorder, req: Request) Reply {
                return .{ .slot = req.slot, .request_step = req.step, .submitted = req.proposal, .step = self.step, .first = self.first, .previous = self.previous };
            }
        };

        pub const Action = union(enum) { wait, broadcast, decide: Value };
        pub const Proposer = struct {
            slot: SlotId,
            step: u64 = 4,
            proposal: Proposal,
            preferred: bool,
            seen: [voters]bool = @splat(false),
            replies: usize = 0,
            newest: ?Reply = null,
            first: Proposal = .{},
            previous: Proposal = .{},
            all_high: bool = true,
            decided: ?Value = null,
            priorities: [voters]?u32 = @splat(null),

            /// The configuration fixes the preferred voter for this slot.
            /// Before any send, bind that voter's initial value durably, so a
            /// restarted preferred proposer cannot offer a second fast value.
            /// store.bind must atomically insert or return the existing value.
            pub fn init(slot: SlotId, id: u8, value: Value, store: anytype) !Proposer {
                if (id >= voters) return error.UnknownVoter;
                const initial = if (id == preferred_voter) try store.bind(slot, value) else value;
                return .{ .slot = slot, .preferred = id == preferred_voter, .proposal = .{ .priority = high, .author = id, .value = initial } };
            }

            pub fn request(self: *Proposer, to: usize, random: std.Random) !Request {
                if (to >= voters) return error.UnknownVoter;
                if (self.decided != null) return error.AlreadyDecided;
                var proposal = self.proposal;
                if (self.step % 4 == 0 and (self.step != 4 or !self.preferred)) {
                    // Retransmission to one recorder retains that step's priority.
                    const priority = self.priorities[to] orelse random.intRangeLessThan(u32, 1, high);
                    proposal.priority = priority;
                }
                self.priorities[to] = proposal.priority;
                return .{ .slot = self.slot, .step = self.step, .proposal = proposal };
            }

            fn decide(self: *Proposer, value: Value) Action {
                self.decided = value;
                return .{ .decide = value };
            }

            pub fn receive(self: *Proposer, recorder: usize, reply: Reply) !Action {
                if (recorder >= voters) return error.UnknownVoter;
                if (!std.meta.eql(self.slot, reply.slot)) return error.WrongSlot;
                if (self.decided != null or reply.request_step != self.step or self.seen[recorder]) return .wait;
                // A delayed reply from a pre-crash proposer may carry the
                // same slot and step while acknowledging a different value.
                var issued = self.proposal;
                issued.priority = self.priorities[recorder] orelse return .wait;
                if (!std.meta.eql(issued, reply.submitted)) return .wait;
                if (reply.step < self.step or !reply.first.valid() or
                    (!reply.previous.valid() and !std.meta.eql(reply.previous, Proposal{}))) return error.InvalidReply;
                self.seen[recorder] = true;
                self.replies += 1;
                if (self.newest == null or reply.step >= self.newest.?.step) self.newest = reply;
                self.first = self.first.best(reply.first);
                self.previous = self.previous.best(reply.previous);
                self.all_high = self.all_high and reply.first.priority == high;
                if (self.replies < quorum) return .wait;

                const newest = self.newest.?;
                if (newest.step > self.step) {
                    self.step = newest.step;
                    self.proposal = newest.first;
                } else {
                    switch (self.step % 4) {
                        0 => {
                            if (self.all_high) return self.decide(self.first.value);
                            self.proposal = self.first;
                        },
                        1 => {},
                        2 => if (std.meta.eql(self.proposal, self.previous)) return self.decide(self.proposal.value),
                        3 => self.proposal = self.previous,
                        else => unreachable,
                    }
                    self.step = std.math.add(u64, self.step, 1) catch return error.StepExhausted;
                }
                self.seen = @splat(false);
                self.replies = 0;
                self.newest = null;
                self.first = .{};
                self.previous = .{};
                self.all_high = true;
                self.priorities = @splat(null);
                return .broadcast;
            }
        };
    };
}

test {
    _ = @import("contracts.zig");
    _ = wire;
}
