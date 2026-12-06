// SPDX-License-Identifier: Apache-2.0

//! Single-slot QuePaxa, following algorithms 3 and 4 of Tennage et al.
//! Callers supply a fixed preferred proposer per slot and one durable recorder
//! per replica. Slot selection, hedging timers and learning live in the driver.
const std = @import("std");

const high = std.math.maxInt(u32);
const Proposal = packed struct(u64) {
    value: u24,
    author: u8,
    priority: u32,

    fn best(a: Proposal, b: Proposal) Proposal {
        return @bitCast(@max(@as(u64, @bitCast(a)), @as(u64, @bitCast(b))));
    }
};
const nil: Proposal = @bitCast(@as(u64, 0));

pub const Request = struct { step: u32, proposal: Proposal };
pub const Reply = struct { request_step: u32, step: u32, first: Proposal, previous: Proposal };

pub const Recorder = struct {
    step: u32 = 0,
    first: Proposal = nil,
    current: Proposal = nil,
    previous: Proposal = nil,

    pub fn record(self: *Recorder, req: Request) Reply {
        if (req.step > self.step) {
            self.previous = if (req.step == self.step + 1) self.current else nil;
            self.step = req.step;
            self.first = req.proposal;
            self.current = req.proposal;
        } else if (req.step == self.step) {
            self.current = self.current.best(req.proposal);
        }
        return .{ .request_step = req.step, .step = self.step, .first = self.first, .previous = self.previous };
    }
};

pub const Action = union(enum) { wait, broadcast, decide: u24 };

pub const Proposer = struct {
    step: u32 = 4,
    proposal: Proposal,
    seen: [3]bool = @splat(false),
    first_reply: ?Reply = null,

    pub fn init(id: u8, value: u24) Proposer {
        return .{ .proposal = .{ .priority = high, .author = id, .value = value } };
    }

    pub fn request(self: Proposer, preferred: bool, random: std.Random) Request {
        var proposal = self.proposal;
        if (self.step % 4 == 0 and (self.step != 4 or !preferred))
            proposal.priority = random.intRangeLessThan(u32, 1, high);
        return .{ .step = self.step, .proposal = proposal };
    }

    pub fn receive(self: *Proposer, recorder: usize, reply: Reply) Action {
        if (reply.request_step != self.step or self.seen[recorder]) return .wait;
        self.seen[recorder] = true;
        const first = self.first_reply orelse {
            self.first_reply = reply;
            return .wait;
        };
        self.first_reply = null;
        self.seen = @splat(false);
        const newest = if (first.step > reply.step) first else reply;
        if (newest.step > self.step) {
            self.step = newest.step;
            self.proposal = newest.first;
            return .broadcast;
        }
        const previous = first.previous.best(reply.previous);
        switch (self.step % 4) {
            0 => {
                if (first.first.priority == high and reply.first.priority == high)
                    return .{ .decide = first.first.value };
                self.proposal = first.first.best(reply.first);
            },
            1 => {},
            2 => if (@as(u64, @bitCast(self.proposal)) == @as(u64, @bitCast(previous)))
                return .{ .decide = self.proposal.value },
            3 => self.proposal = previous,
            else => unreachable,
        }
        self.step += 1;
        return .broadcast;
    }
};
