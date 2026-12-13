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

//! One bounded, close-on-exec control socket per remote node on a trusted
//! cluster network. Node zero releases the NCCL ID only after every node
//! presents a distinct index and the same job digest. No shared files.
const std = @import("std");
const parallel = @import("../ops/cuda/data_parallel.zig");
const c = std.c;
const errno = std.posix.errno;
const flags = c.SOCK.NONBLOCK | c.SOCK.CLOEXEC;
const heartbeat_ms = 1000;
const peer_timeout_ms = 30000;
const Message = enum(u8) { alive, done, success };

var stopping = std.atomic.Value(bool).init(false);

fn stop(_: std.posix.SIG) callconv(.c) void {
    stopping.store(true, .release);
}

pub fn installSignals() void {
    const act = std.posix.Sigaction{
        .handler = .{ .handler = stop },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    for ([_]std.posix.SIG{ .INT, .TERM, .HUP }) |sig| std.posix.sigaction(sig, &act, null);
}

fn clock(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .awake).toMilliseconds();
}

const Deadline = struct {
    io: std.Io,
    end: i64,

    fn check(self: Deadline) !void {
        if (stopping.load(.acquire)) return error.TrainingInterrupted;
        if (clock(self.io) >= self.end) return error.TrainingTimeout;
    }

    fn wait(self: Deadline, fd: c.fd_t, events: i16) !void {
        var pollfd = [_]c.pollfd{.{ .fd = fd, .events = events }};
        while (true) {
            try self.check();
            const rc = c.poll(&pollfd, 1, 100);
            if (rc > 0) return;
            if (rc < 0 and errno(rc) != .INTR) return error.TrainingPollFailed;
        }
    }

    fn read(self: Deadline, fd: c.fd_t, bytes: []u8) !void {
        var offset: usize = 0;
        while (offset < bytes.len) {
            try self.wait(fd, c.POLL.IN);
            const n = c.recv(fd, bytes[offset..].ptr, bytes.len - offset, 0);
            if (n < 0 and (errno(n) == .AGAIN or errno(n) == .INTR)) continue;
            if (n <= 0) return error.TrainingPeerLost;
            offset += @intCast(n);
        }
    }

    fn write(self: Deadline, fd: c.fd_t, bytes: []const u8) !void {
        var offset: usize = 0;
        while (offset < bytes.len) {
            try self.wait(fd, c.POLL.OUT);
            const n = c.send(fd, bytes[offset..].ptr, bytes.len - offset, c.MSG.NOSIGNAL);
            if (n < 0 and (errno(n) == .AGAIN or errno(n) == .INTR)) continue;
            if (n <= 0) return error.TrainingPeerLost;
            offset += @intCast(n);
        }
    }

    fn connect(self: Deadline, addr: *const c.addrinfo, leader: bool) !c.fd_t {
        while (true) {
            try self.check();
            const fd = c.socket(@intCast(addr.family), c.SOCK.STREAM | flags, 0);
            if (fd < 0) return error.TrainingSocketFailed;
            var keep = false;
            defer if (!keep) {
                _ = c.close(fd);
            };
            const address = addr.addr orelse return error.InvalidTrainingEndpoint;
            if (leader) {
                const one: c_int = 1;
                if (c.setsockopt(fd, c.SOL.SOCKET, c.SO.REUSEADDR, &one, @sizeOf(c_int)) != 0 or
                    c.bind(fd, address, addr.addrlen) != 0 or c.listen(fd, 512) != 0) return error.TrainingListenFailed;
            } else {
                const rc = c.connect(fd, address, addr.addrlen);
                if (rc < 0) {
                    if (errno(rc) != .INPROGRESS) return error.TrainingConnectFailed;
                    try self.wait(fd, c.POLL.OUT);
                    var code: c_int = 0;
                    var len: c.socklen_t = @sizeOf(c_int);
                    if (c.getsockopt(fd, c.SOL.SOCKET, c.SO.ERROR, &code, &len) != 0) return error.TrainingConnectFailed;
                    if (code != 0) {
                        // Other nodes may arrive before the leader.
                        _ = c.poll(&.{}, 0, 200);
                        continue;
                    }
                }
            }
            keep = true;
            return fd;
        }
    }
};

const Peer = struct {
    fd: c.fd_t = -1,
    last_seen: i64 = 0,
    done: bool = false,
};

pub const Job = struct {
    io: std.Io,
    leader: bool,
    id: parallel.Id,
    peers: []Peer,
    pollfds: []c.pollfd,
    last_sent: i64 = 0,
    notified: bool = false,

    pub fn init(arena: std.mem.Allocator, io: std.Io, nodes: u16, node: u16, host: []const u8, port: u16, timeout: u32, identity: [32]u8, lib: *std.DynLib) !Job {
        const count = if (node == 0) nodes - 1 else 1;
        var job = Job{ .io = io, .leader = node == 0, .id = undefined, .peers = try arena.alloc(Peer, count), .pollfds = try arena.alloc(c.pollfd, count) };
        @memset(job.peers, .{});
        errdefer job.deinit();
        if (nodes == 1) {
            job.id = try parallel.uniqueId(lib);
            return job;
        }
        const deadline = Deadline{ .io = io, .end = clock(io) + @as(i64, timeout) * 1000 };
        const name = try arena.dupeSentinel(u8, host, 0);
        const service = try std.fmt.allocPrintSentinel(arena, "{d}", .{port}, 0);
        var hints = std.mem.zeroes(c.addrinfo);
        hints.family = c.AF.INET;
        hints.socktype = c.SOCK.STREAM;
        var addresses: ?*c.addrinfo = null;
        if (@backingInt(c.getaddrinfo(name.ptr, service.ptr, &hints, &addresses)) != 0) return error.UnknownTrainingHost;
        const addr = addresses orelse return error.UnknownTrainingHost;
        defer c.freeaddrinfo(addr);
        var hello: [34]u8 = undefined;
        if (job.leader) {
            const listener = try deadline.connect(addr, true);
            defer _ = c.close(listener);
            var joined: usize = 0;
            while (joined < count) {
                try deadline.wait(listener, c.POLL.IN);
                const fd = c.accept4(listener, null, null, flags);
                if (fd < 0) {
                    if (errno(fd) == .AGAIN or errno(fd) == .INTR) continue;
                    return error.TrainingAcceptFailed;
                }
                errdefer _ = c.close(fd);
                try deadline.read(fd, &hello);
                const rank = std.mem.readInt(u16, hello[0..2], .big);
                if (!std.mem.eql(u8, hello[2..], &identity)) return error.TrainingJobMismatch;
                if (rank == 0 or rank >= nodes or job.peers[rank - 1].fd >= 0) return error.InvalidTrainingNode;
                job.peers[rank - 1].fd = fd;
                joined += 1;
            }
            job.id = try parallel.uniqueId(lib);
            for (job.peers) |peer| try deadline.write(peer.fd, &job.id.bytes);
        } else {
            const fd = try deadline.connect(addr, false);
            job.peers[0].fd = fd;
            std.mem.writeInt(u16, hello[0..2], node, .big);
            @memcpy(hello[2..], &identity);
            try deadline.write(fd, &hello);
            try deadline.read(fd, &job.id.bytes);
        }
        const start = job.now();
        for (job.peers, job.pollfds) |*peer, *pfd| {
            peer.last_seen = start;
            pfd.* = .{ .fd = peer.fd, .events = c.POLL.IN };
        }
        return job;
    }

    pub fn now(self: Job) i64 {
        return clock(self.io);
    }

    pub fn deinit(self: *Job) void {
        for (self.peers) |peer| if (peer.fd >= 0) {
            _ = c.close(peer.fd);
        };
    }

    /// Closing a control connection aborts the other launchers. A successful
    /// local exit is provisional until node zero confirms all nodes succeeded.
    pub fn progress(self: *Job, local_done: bool, end: i64) !bool {
        const deadline = Deadline{ .io = self.io, .end = end };
        try deadline.check();
        if (self.peers.len == 0) {
            if (!local_done) _ = c.poll(&.{}, 0, 100);
            return local_done;
        }
        const rc = c.poll(self.pollfds.ptr, self.pollfds.len, 100);
        if (rc < 0) {
            if (errno(rc) == .INTR) return false;
            return error.TrainingPollFailed;
        }
        const time = self.now();
        var finished = local_done;
        for (self.pollfds, self.peers) |pfd, *peer| {
            if (pfd.revents != 0) {
                var msg: [1]u8 = undefined;
                try deadline.read(peer.fd, &msg);
                switch (msg[0]) {
                    @backingInt(Message.alive) => {},
                    @backingInt(Message.done) => if (self.leader) {
                        peer.done = true;
                    } else return error.InvalidTrainingMessage,
                    @backingInt(Message.success) => if (!self.leader and self.notified) return true else return error.InvalidTrainingMessage,
                    else => return error.InvalidTrainingMessage,
                }
                peer.last_seen = time;
            }
            if (time - peer.last_seen > peer_timeout_ms) return error.TrainingHeartbeatTimeout;
            finished = finished and peer.done;
        }
        const done = !self.leader and local_done and !self.notified;
        if (finished or done or time - self.last_sent >= heartbeat_ms) {
            const message: Message = if (finished) .success else if (done) .done else .alive;
            for (self.peers) |peer| try deadline.write(peer.fd, &.{@backingInt(message)});
            self.last_sent = time;
            if (done) self.notified = true;
        }
        return finished;
    }
};
