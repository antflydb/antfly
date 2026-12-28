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

//! Private transfer of the two already encrypted managed checkpoint files.
//! Neither a request nor a successful copy grants authority to install. The
//! driver validates the committed replacement and pins its donor and local
//! staging directory exclusively until release. Recheck live authority at
//! import. Only Request and Chunk travel over the authenticated peer link.
const std = @import("std");
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const detached = @import("../../metadata/detached_proof.zig");
const Voter = @import("../../raft/transport/managed_checkpoint_activation.zig").Voter;
const change = @import("../../metadata/managed_checkpoint_change.zig");
const successor = @import("../../metadata/managed_checkpoint_successor.zig");
const wire = @import("managed_apply_snapshot.zig");
const Converted = @import("managed_checkpoint_conversion.zig").Converted;
const Files = @import("../managed_learner_transfer.zig").Files;
const private = @import("../../storage/snapshot_files.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
const File = std.Io.File;
const Dir = std.Io.Dir;
const Digest = [32]u8;
const Sha = std.crypto.hash.sha2.Sha256;

pub const max_chunk_bytes = 1024 * 1024;
pub const Component = enum(u8) { projection = 0, primary = 1 };
const parts = [_]Component{ .projection, .primary };

pub const Request = struct {
    transfer: Digest,
    recipient: u64,
    component: Component,
    offset: u64,
};

pub const FrameProof = detached.ConsensusProof.Detached;

pub const Chunk = struct {
    request: Request,
    bytes: []const u8,
    proof: FrameProof,
};

/// Borrow only the current authenticated assignment. Both roles must be
/// successor members. Only a surviving original may donate either seal.
pub const Enrollment = struct {
    donor: Voter,
    recipient: Voter,
    verifier: *const signing.PqPublicKey,

    pub fn resolve(replacement: successor.Replacement, binding: Binding, recipient: u64) !Enrollment {
        const cut = binding.seal.cut;
        const voters = replacement.voters;
        if (binding.ref.data_group != replacement.sealed.cut.group or cut.group != binding.ref.data_group or
            (binding.phase == .source and !std.meta.eql(binding.seal, replacement.sealed)) or
            replacement.previous.replicas.len != voters.len or replacement.keys.len != voters.len)
            return error.CheckpointActivationChanged;
        var sender: ?usize = null;
        var target: ?usize = null;
        for (voters, 0..) |voter, i| {
            if (voter.node == cut.donor) sender = i;
            if (voter.node == recipient) target = i;
        }
        const from = sender orelse return error.PlacementIdentityMismatch;
        const to = target orelse return error.PlacementIdentityMismatch;
        if (from == to or replacement.previous.replicas[from].identity.node_id != cut.donor)
            return error.PlacementIdentityMismatch;
        return .{ .donor = voters[from], .recipient = voters[to], .verifier = &replacement.keys[from] };
    }

    fn message(self: Enrollment, binding: Binding, request: Request, bytes: []const u8) !Digest {
        const cut = binding.seal.cut;
        if (self.donor.node != cut.donor or self.recipient.node != request.recipient or
            self.donor.node == self.recipient.node or self.donor.reporter == 0 or self.recipient.reporter == 0 or
            !std.meta.eql(self.donor.pq_key_id, signing.pqKeyId(self.verifier)))
            return error.StoreRootEnrollmentChanged;
        var hash = Sha.init(.{});
        hash.update("antfly/managed-checkpoint/relay-frame/v1");
        hash.update(&binding.ref.operation);
        hash.update(if (binding.phase == .source) "source" else "converted");
        hash.update(&binding.seal.manifest_sha256);
        hash.update(&cut.cohort);
        hash.update(&request.transfer);
        hash.update(&.{@backingInt(request.component)});
        for ([_]u64{ binding.ref.data_group, cut.term, cut.index, request.offset, bytes.len }) |n|
            hash.update(&std.mem.toBytes(std.mem.nativeToBig(u64, n)));
        for ([_]Voter{ self.donor, self.recipient }) |member| {
            for ([_]u64{ member.node, member.store, member.reporter }) |n|
                hash.update(&std.mem.toBytes(std.mem.nativeToBig(u64, n)));
            hash.update(&std.mem.toBytes(std.mem.nativeToBig(u128, member.physical_root)));
            hash.update(&member.classical_key);
            hash.update(&member.pq_key_id);
        }
        var ciphertext_sha256: Digest = undefined;
        Sha.hash(bytes, &ciphertext_sha256, .{});
        hash.update(&ciphertext_sha256);
        return hash.finalResult();
    }
};

/// Local physical owner, never part of Request or Chunk.
pub const Origin = struct {
    alloc: A,
    root: []const u8,
    node: u64,

    fn issue(self: Origin, io: std.Io, enrollment: Enrollment, digest: Digest) !FrameProof {
        const voter = enrollment.donor;
        if (voter.node != self.node) return error.PlacementIdentityMismatch;
        var root = try signing.load(self.alloc, io, self.root);
        defer std.crypto.secureZero(u8, &root.seed);
        if (root.root_incarnation != voter.physical_root or !std.meta.eql(root.public_key, voter.classical_key))
            return error.StoreRootEnrollmentChanged;
        var pq = (try signing.loadPqIdentity(self.alloc, io, self.root, voter.physical_root)) orelse return error.MissingCheckpointSigningIdentity;
        defer std.crypto.secureZero(u8, &pq.seed);
        if (!std.meta.eql(pq.key_id, voter.pq_key_id)) return error.StoreRootEnrollmentChanged;
        const proof = try detached.ConsensusProof.sign(.raft_checkpoint_relay_frame, root, &pq, digest);
        // The two local identities are separate checkpoints. Detect a
        // physical owner change while opening and using the signing pair.
        const current = try signing.loadPublic(self.alloc, io, self.root);
        if (current.root_incarnation != voter.physical_root or !std.meta.eql(current.public_key, voter.classical_key))
            return error.StoreRootEnrollmentChanged;
        return proof.detach(enrollment.verifier);
    }
};

/// Always supplied locally, never reconstructed from the peer request.
pub const Binding = struct {
    ref: change.Reference,
    phase: enum { source, converted },
    seal: successor.Seal,

    fn authenticate(self: Binding, a: A, authority: wire.Authority, sealed: []const u8) !wire.CohortManifest {
        try self.ref.validate();
        if (self.ref.data_group != self.seal.cut.group or sealed.len == 0 or sealed.len > change.max_manifest)
            return error.CheckpointActivationChanged;
        var digest: Digest = undefined;
        Sha.hash(sealed, &digest, .{});
        if (!std.meta.eql(digest, self.seal.manifest_sha256)) return error.CheckpointActivationChanged;
        return authority.openCohortManifest(a, self.seal.cut, sealed);
    }

    // The authenticated manifest binds the exact cut, lengths and both
    // ciphertext digests. Do not use peer names or serialize local paths.
    fn id(self: Binding) Digest {
        var hash = Sha.init(.{});
        // Unsigned partial files are not resumable signed prefixes.
        hash.update("antfly/managed-checkpoint/signed-transfer/v1");
        hash.update(&self.ref.operation);
        hash.update(if (self.phase == .source) "source" else "converted");
        hash.update(&self.seal.manifest_sha256);
        var out: Digest = undefined;
        hash.final(&out);
        return out;
    }

    fn path(self: Binding, a: A, directory: []const u8, component: Component) ![]u8 {
        var buf: [128]u8 = undefined;
        const name = try std.fmt.bufPrint(&buf, "checkpoint-{x}.{s}.receiving", .{ &self.id(), @tagName(component) });
        return std.fs.path.join(a, &.{ directory, name });
    }

    /// Retry cleanup even after a failed open, partial delete or cold boot.
    /// Close any receiver and release its borrowed Files first.
    pub fn cleanup(self: Binding, a: A, io: std.Io, directory: []const u8) !void {
        try self.ref.validate();
        for (parts) |part| {
            const name = try self.path(a, directory, part);
            defer a.free(name);
            Dir.cwd().deleteFile(io, name) catch |err| if (err != error.FileNotFound) return err;
        }
        try fs.syncDirPortable(io, directory);
    }
};

fn descriptor(manifest: *const wire.CohortManifest, part: Component) wire.CohortFile {
    return switch (part) {
        .projection => manifest.projection,
        .primary => manifest.primary,
    };
}

fn unchanged(before: File.Stat, after: File.Stat) !void {
    if (after.kind != .file or before.inode != after.inode or before.size != after.size or
        !std.meta.eql(before.mtime, after.mtime) or !std.meta.eql(before.ctime, after.ctime))
        return error.SourceFileChanged;
}

// Use the manifest's ciphertext digest. Check cancellation between bounded
// reads even during cold revalidation of a very large complete primary.
fn verify(io: std.Io, file: File, expected: wire.CohortFile, context: Context) !File.Stat {
    const before = try file.stat(io);
    if (before.kind != .file or before.size != expected.bytes) return error.InvalidSnapshot;
    var hash = Sha.init(.{});
    var scratch: [64 * 1024]u8 = undefined;
    var offset: u64 = 0;
    while (offset < before.size) {
        try context.ensureActive();
        const bytes = scratch[0..@min(scratch.len, before.size - offset)];
        if (try file.readPositionalAll(io, bytes, offset) != bytes.len) return error.SourceFileChanged;
        hash.update(bytes);
        offset += bytes.len;
    }
    var digest: Digest = undefined;
    hash.final(&digest);
    if (!std.meta.eql(digest, expected.sha256)) return error.InvalidSnapshot;
    try unchanged(before, try file.stat(io));
    return before;
}

pub const Sender = struct {
    io: std.Io,
    binding: Binding,
    files: [2]File,
    stamps: [2]File.Stat,

    pub fn open(a: A, io: std.Io, authority: wire.Authority, binding: Binding, input: Files, context: Context) !Sender {
        if (binding.phase != .source) return error.CheckpointActivationChanged;
        const manifest = try binding.authenticate(a, authority, input.sealed_manifest);
        return init(io, binding, manifest, input.projection_path, input.primary_path, context);
    }

    pub fn openConverted(a: A, io: std.Io, authority: wire.Authority, binding: Binding, input: *const Converted, context: Context) !Sender {
        if (binding.phase != .converted or !input.selection.matchesCheckpoint(.{ .cut = binding.seal.cut, .manifest_sha256 = binding.seal.manifest_sha256 }))
            return error.CheckpointActivationChanged;
        const manifest = try binding.authenticate(a, authority, input.sealed_manifest);
        if (!std.meta.eql(manifest, input.manifest)) return error.CheckpointActivationChanged;
        return init(io, binding, manifest, input.projection_path, input.primary_path, context);
    }

    fn init(io: std.Io, binding: Binding, manifest: wire.CohortManifest, projection: []const u8, primary: []const u8, context: Context) !Sender {
        var sender: Sender = .{ .io = io, .binding = binding, .files = undefined, .stamps = undefined };
        var count: usize = 0;
        errdefer for (sender.files[0..count]) |file| file.close(io);
        for (parts, [_][]const u8{ projection, primary }, 0..) |part, name, i| {
            try context.ensureActive();
            sender.files[i] = try Dir.cwd().openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
            count += 1;
            sender.stamps[i] = try verify(io, sender.files[i], descriptor(&manifest, part), context);
        }
        return sender;
    }

    pub fn deinit(self: *Sender) void {
        for (self.files) |file| file.close(self.io);
        self.* = undefined;
    }

    /// The returned chunk borrows only the caller's scratch buffer.
    pub fn read(self: *const Sender, origin: Origin, enrollment: Enrollment, request: Request, scratch: []u8, context: Context) !Chunk {
        try context.ensureActive();
        const i = @backingInt(request.component);
        const stamp = self.stamps[i];
        if (!std.meta.eql(request.transfer, self.binding.id()) or request.offset >= stamp.size or scratch.len == 0)
            return error.InvalidSnapshot;
        const bytes = scratch[0..@min(scratch.len, max_chunk_bytes, stamp.size - request.offset)];
        if (try self.files[i].readPositionalAll(self.io, bytes, request.offset) != bytes.len) return error.SourceFileChanged;
        try unchanged(stamp, try self.files[i].stat(self.io));
        try context.ensureActive();
        const digest = try enrollment.message(self.binding, request, bytes);
        const proof = try origin.issue(self.io, enrollment, digest);
        try context.ensureActive();
        return .{ .request = request, .bytes = bytes, .proof = proof };
    }
};

pub const Receiver = struct {
    a: A,
    io: std.Io,
    binding: Binding,
    recipient: u64,
    manifest: wire.CohortManifest,
    sealed: []u8,
    paths: [2][]u8,
    files: [2]File,
    offsets: [2]u64,
    closed: bool = false,

    /// A fresh receiver only needs the approved manifest and server-owned
    /// directory. Untrusted lengths are hints until finish rehashes both
    /// components. Discard and retry on a torn or corrupt durable prefix.
    pub fn open(a: A, io: std.Io, directory: []const u8, authority: wire.Authority, binding: Binding, recipient: u64, sealed: []const u8, context: Context) !Receiver {
        try context.ensureActive();
        if (recipient == 0 or recipient == binding.seal.cut.donor) return error.PlacementIdentityMismatch;
        const manifest = try binding.authenticate(a, authority, sealed);
        var receiver: Receiver = .{
            .a = a,
            .io = io,
            .binding = binding,
            .recipient = recipient,
            .manifest = manifest,
            .sealed = try a.dupe(u8, sealed),
            .paths = undefined,
            .files = undefined,
            .offsets = undefined,
        };
        errdefer a.free(receiver.sealed);
        var count: usize = 0;
        errdefer for (0..count) |i| {
            receiver.files[i].close(io);
            a.free(receiver.paths[i]);
        };
        for (parts, 0..) |part, i| {
            const name = try binding.path(a, directory, part);
            const file = private.create(io, .cwd(), name, .preserve) catch |err| {
                a.free(name);
                return err;
            };
            receiver.paths[i] = name;
            receiver.files[i] = file;
            count += 1;
            const size = try private.stagingSize(io, file);
            if (size > descriptor(&manifest, part).bytes or (i == 1 and size > 0 and receiver.offsets[0] != manifest.projection.bytes))
                return error.InvalidSnapshot;
            receiver.offsets[i] = size;
            try file.sync(io);
        }
        try fs.syncDirPortable(io, directory);
        return receiver;
    }

    fn close(self: *Receiver) void {
        if (!self.closed) for (self.files) |file| file.close(self.io);
        self.closed = true;
    }

    /// Retain partial files by default so a lost link or cancellation can
    /// resume. Call discard before deinit to abandon or after durable import.
    pub fn deinit(self: *Receiver) void {
        self.close();
        for (self.paths) |name| self.a.free(name);
        self.a.free(self.sealed);
        self.* = undefined;
    }

    pub fn discard(self: *Receiver) !void {
        self.close();
        try self.binding.cleanup(self.a, self.io, std.fs.path.dirname(self.paths[0]) orelse ".");
    }

    pub fn next(self: *const Receiver) ?Request {
        if (self.closed) return null;
        for (parts, 0..) |part, i| {
            if (self.offsets[i] < descriptor(&self.manifest, part).bytes)
                return .{ .transfer = self.binding.id(), .recipient = self.recipient, .component = part, .offset = self.offsets[i] };
        }
        return null;
    }

    /// Never seek to a peer-selected offset. On write or sync failure close
    /// and reopen before another request. Lost acknowledgments recover via next.
    pub fn accept(self: *Receiver, enrollment: Enrollment, chunk: *const Chunk, context: Context) !void {
        try context.ensureActive();
        const request = self.next() orelse return error.InvalidSnapshot;
        if (!std.meta.eql(request, chunk.request) or chunk.bytes.len == 0 or chunk.bytes.len > max_chunk_bytes or
            chunk.bytes.len > descriptor(&self.manifest, request.component).bytes - request.offset)
            return error.InvalidSnapshot;
        // Authenticate before the first write, including on resume. A bad
        // relay must leave both the cursor and the durable prefix unchanged.
        const digest = try enrollment.message(self.binding, request, chunk.bytes);
        try chunk.proof.verifyEnrolled(.raft_checkpoint_relay_frame, enrollment.donor.classical_key, enrollment.verifier, digest);
        try context.ensureActive();
        const i = @backingInt(request.component);
        const file = self.files[i];
        errdefer self.close();
        if (try private.stagingSize(self.io, file) != request.offset) return error.SourceFileChanged;
        try file.writePositionalAll(self.io, chunk.bytes, request.offset);
        try file.sync(self.io);
        self.offsets[i] += chunk.bytes.len;
    }

    /// The result borrows this receiver. Keep ownership through authenticated
    /// import. No partial file or cached verification result can authorize it.
    pub fn finish(self: *const Receiver, context: Context) !Files {
        try context.ensureActive();
        if (self.closed or self.next() != null) return error.InvalidSnapshot;
        var stamps: [2]File.Stat = undefined;
        for (parts, 0..) |part, i| {
            _ = try private.stagingSize(self.io, self.files[i]);
            stamps[i] = try verify(self.io, self.files[i], descriptor(&self.manifest, part), context);
        }
        for (self.paths, stamps) |name, stamp| {
            const named = try Dir.cwd().statFile(self.io, name, .{ .follow_symlinks = false });
            try unchanged(stamp, named);
            if (!private.canLink(named)) return error.InvalidSnapshotStagingFile;
        }
        try context.ensureActive();
        return .{ .sealed_manifest = self.sealed, .projection_path = self.paths[0], .primary_path = self.paths[1] };
    }
};

const TransferFixture = if (@import("builtin").is_test) struct {
    fn voter(a: A, io: std.Io, root: []const u8, node: u64, public: *signing.PqPublicKey) !Voter {
        const ed = try signing.loadOrCreatePublic(a, io, root);
        var pq = try signing.preparePqIdentity(a, io, root);
        defer std.crypto.secureZero(u8, &pq.seed);
        public.* = try pq.verifier();
        return .{
            .node = node,
            .store = node,
            .physical_root = ed.root_incarnation,
            .classical_key = ed.public_key,
            .reporter = node + 10,
            .pq_key_id = pq.key_id,
        };
    }

    fn encrypt(a: A, io: std.Io, authority: wire.Authority, cut: wire.CohortCut, projection: []const u8, primary: []const u8) !wire.CohortManifest {
        var manifest: wire.CohortManifest = .{ .cut = cut, .primary_receipt = null, .decoder = .{}, .projection = undefined, .primary = undefined };
        for (parts, [_][]const u8{ projection, primary }) |part, name| {
            const file = try private.create(io, .cwd(), name, .exclusive);
            defer file.close(io);
            var key: [224]u8 = undefined;
            const identity = switch (part) {
                .projection => try authority.cohortProjectionIdentity(cut, &key),
                .primary => try authority.cohortPrimaryIdentity(cut, &key),
            };
            var buffer: [4096]u8 = undefined;
            var writer = file.writer(io, &buffer);
            var stream = try local.storage_encrypted_backup.Sealer.initScoped(a, io, authority.provider, identity, "test", &writer.interface);
            defer stream.deinit(a);
            try stream.interface.writeAll("private replica content");
            try stream.finish();
            try writer.end();
            const measured = try wire.CohortFile.measure(io, name);
            switch (part) {
                .projection => manifest.projection = measured,
                .primary => manifest.primary = measured,
            }
        }
        return manifest;
    }
} else struct {};

test "managed checkpoint activation encrypted file transfer resumes both components and binds operation and phase" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"transfer","keys":[{"id":"transfer","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    const dir = std.fs.path.dirname(key_path).?;
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const authority: wire.Authority = .{ .scope = @splat(42), .provider = ring.provider() };
    const projection = try std.fs.path.join(a, &.{ dir, "donor.projection" });
    defer a.free(projection);
    const primary = try std.fs.path.join(a, &.{ dir, "donor.primary" });
    defer a.free(primary);
    const cut: wire.CohortCut = .{ .group = 37, .term = 8, .index = 17, .donor = 1, .cohort = @splat(14) };
    const manifest = try TransferFixture.encrypt(a, io, authority, cut, projection, primary);
    const sealed = try authority.sealCohortManifest(a, io, manifest);
    defer a.free(sealed);
    const binding: Binding = .{
        .ref = .{ .data_group = cut.group, .operation = @splat(7) },
        .phase = .source,
        .seal = try successor.Seal.open(a, authority, cut, sealed),
    };
    var other_root = t.tmpDir(.{});
    defer other_root.cleanup();
    const other_dir = try other_root.dir.realPathFileAlloc(io, ".", a);
    defer a.free(other_dir);
    var donor_key: signing.PqPublicKey = undefined;
    var other_key: signing.PqPublicKey = undefined;
    const origin: Origin = .{ .alloc = a, .root = dir, .node = cut.donor };
    const other_origin: Origin = .{ .alloc = a, .root = other_dir, .node = 2 };
    const recipient: Voter = .{ .node = 4, .store = 4, .physical_root = 32, .reporter = 14, .classical_key = @splat(9), .pq_key_id = @splat(11) };
    const enrollment: Enrollment = .{
        .donor = try TransferFixture.voter(a, io, dir, origin.node, &donor_key),
        .recipient = recipient,
        .verifier = &donor_key,
    };
    const other_enrollment: Enrollment = .{
        .donor = try TransferFixture.voter(a, io, other_dir, other_origin.node, &other_key),
        .recipient = recipient,
        .verifier = &other_key,
    };
    const files: Files = .{ .sealed_manifest = sealed, .projection_path = projection, .primary_path = primary };
    var sender = try Sender.open(a, io, authority, binding, files, .{});
    defer sender.deinit();
    var bad = binding;
    bad.seal.manifest_sha256[0] ^= 1;
    try t.expectError(error.CheckpointActivationChanged, Receiver.open(a, io, dir, authority, bad, recipient.node, sealed, .{}));
    var converted = binding;
    converted.phase = .converted;
    try t.expectError(error.CheckpointActivationChanged, Sender.open(a, io, authority, converted, files, .{}));
    const next_projection = try std.fs.path.join(a, &.{ other_dir, "converted.projection" });
    defer a.free(next_projection);
    const next_primary = try std.fs.path.join(a, &.{ other_dir, "converted.primary" });
    defer a.free(next_primary);
    const next_cut: wire.CohortCut = .{ .group = cut.group, .term = 9, .index = 20, .donor = other_origin.node, .cohort = @splat(15) };
    const next_manifest = try TransferFixture.encrypt(a, io, authority, next_cut, next_projection, next_primary);
    const next_sealed = try authority.sealCohortManifest(a, io, next_manifest);
    defer a.free(next_sealed);
    converted.seal = try successor.Seal.open(a, authority, next_cut, next_sealed);
    const converted_files: Converted = .{
        .selection = .{ .cut = next_cut, .manifest_sha256 = converted.seal.manifest_sha256 },
        .manifest = next_manifest,
        .sealed_manifest = next_sealed,
        .projection_path = next_projection,
        .primary_path = next_primary,
    };
    var converted_sender = try Sender.openConverted(a, io, authority, converted, &converted_files, .{});
    defer converted_sender.deinit();
    var scratch: [512]u8 = undefined;
    const stopped: std.atomic.Value(bool) = .init(true);
    const canceled: Context = .{ .cancellation = .fromAtomic(&stopped) };
    {
        var receiver = try Receiver.open(a, io, dir, authority, binding, recipient.node, sealed, .{});
        defer receiver.deinit();
        const first = receiver.next().?;
        try t.expectError(error.InvalidSnapshot, converted_sender.read(other_origin, other_enrollment, first, &scratch, .{}));
        var invalid = first;
        invalid.offset = std.math.maxInt(u64);
        try t.expectError(error.InvalidSnapshot, sender.read(origin, enrollment, invalid, &scratch, .{}));
        var replaced = origin;
        replaced.root = other_dir;
        try t.expectError(error.StoreRootEnrollmentChanged, sender.read(replaced, enrollment, first, scratch[0..11], .{}));
        const chunk = try sender.read(origin, enrollment, first, scratch[0..11], .{});
        try t.expectError(error.Canceled, receiver.accept(enrollment, &chunk, canceled));
        var bad_frame = chunk;
        bad_frame.request = invalid;
        try t.expectError(error.InvalidSnapshot, receiver.accept(enrollment, &bad_frame, .{}));
        bad_frame = chunk;
        bad_frame.bytes = "";
        try t.expectError(error.InvalidSnapshot, receiver.accept(enrollment, &bad_frame, .{}));
        bad_frame.bytes = chunk.bytes[0..10];
        try t.expectError(error.Forbidden, receiver.accept(enrollment, &bad_frame, .{}));
        bad_frame = chunk;
        bad_frame.proof.signature[0] ^= 1;
        try t.expectError(error.Forbidden, receiver.accept(enrollment, &bad_frame, .{}));
        bad_frame = chunk;
        bad_frame.proof.mldsa87[0] = if (bad_frame.proof.mldsa87[0] == 'A') 'B' else 'A';
        try t.expectError(error.Forbidden, receiver.accept(enrollment, &bad_frame, .{}));
        scratch[0] ^= 1;
        try t.expectError(error.Forbidden, receiver.accept(enrollment, &chunk, .{}));
        scratch[0] ^= 1;
        var stale = enrollment;
        stale.verifier = &other_key;
        try t.expectError(error.StoreRootEnrollmentChanged, receiver.accept(stale, &chunk, .{}));
        stale = enrollment;
        stale.recipient.reporter += 1;
        try t.expectError(error.Forbidden, receiver.accept(stale, &chunk, .{}));
        stale = enrollment;
        stale.donor.reporter += 1;
        try t.expectError(error.Forbidden, receiver.accept(stale, &chunk, .{}));
        try t.expectEqualDeep(first, receiver.next().?);
        try t.expectEqual(0, try private.stagingSize(io, receiver.files[0]));
        try receiver.accept(enrollment, &chunk, .{});
        try t.expectError(error.InvalidSnapshot, receiver.accept(enrollment, &chunk, .{}));
        // A replay with the expected next offset still has the old proof.
        bad_frame = chunk;
        bad_frame.request = receiver.next().?;
        try t.expectError(error.Forbidden, receiver.accept(enrollment, &bad_frame, .{}));
        try t.expectEqual(11, try private.stagingSize(io, receiver.files[0]));
        try t.expectError(error.InvalidSnapshot, receiver.finish(.{}));
        try t.expect(private.canLink(try receiver.files[0].stat(io)));
    }
    {
        var other = binding;
        other.ref.operation[0] ^= 1;
        var unrelated = try Receiver.open(a, io, dir, authority, other, recipient.node, sealed, .{});
        defer unrelated.deinit();
        try t.expectEqual(0, unrelated.next().?.offset);
        try t.expectError(error.InvalidSnapshot, sender.read(origin, enrollment, unrelated.next().?, &scratch, .{}));
        var replay = try sender.read(origin, enrollment, .{
            .transfer = binding.id(),
            .recipient = recipient.node,
            .component = .projection,
            .offset = 0,
        }, scratch[0..11], .{});
        replay.request = unrelated.next().?;
        try t.expectError(error.Forbidden, unrelated.accept(enrollment, &replay, .{}));
        try t.expectEqual(0, try private.stagingSize(io, unrelated.files[0]));
        try unrelated.discard();

        var target = try Receiver.open(a, io, dir, authority, converted, recipient.node, next_sealed, .{});
        defer target.deinit();
        replay.request = target.next().?;
        try t.expectError(error.Forbidden, target.accept(other_enrollment, &replay, .{}));
        try t.expectError(error.PlacementIdentityMismatch, converted_sender.read(origin, other_enrollment, replay.request, &scratch, .{}));
        try t.expectEqual(0, try private.stagingSize(io, target.files[0]));
        while (target.next()) |request| {
            const frame = try converted_sender.read(other_origin, other_enrollment, request, &scratch, .{});
            try target.accept(other_enrollment, &frame, .{});
        }
        const ready = try target.finish(.{});
        var verified = try authority.openCohortFiles(a, io, next_cut, ready.sealed_manifest, ready.projection_path, ready.primary_path);
        defer verified.deinit(io);
        try t.expectEqualDeep(next_manifest, verified.manifest);
        try target.discard();
    }
    {
        var receiver = try Receiver.open(a, io, dir, authority, binding, recipient.node, sealed, .{});
        defer receiver.deinit();
        try t.expectEqual(11, receiver.next().?.offset);
        while (receiver.next()) |request| {
            if (request.component == .primary) break;
            try receiver.accept(enrollment, &try sender.read(origin, enrollment, request, &scratch, .{}), .{});
        }
        try receiver.accept(enrollment, &try sender.read(origin, enrollment, receiver.next().?, scratch[0..9], .{}), .{});
    }
    {
        var receiver = try Receiver.open(a, io, dir, authority, binding, recipient.node, sealed, .{});
        defer receiver.deinit();
        try t.expectEqual(Component.primary, receiver.next().?.component);
        try t.expectEqual(9, receiver.next().?.offset);
        while (receiver.next()) |request| try receiver.accept(enrollment, &try sender.read(origin, enrollment, request, &scratch, .{}), .{});
        try t.expectError(error.Canceled, receiver.finish(canceled));
        const ready = try receiver.finish(.{});
        var verified = try authority.openCohortFiles(a, io, cut, ready.sealed_manifest, ready.projection_path, ready.primary_path);
        defer verified.deinit(io);
        try t.expectEqualDeep(manifest, verified.manifest);
        var byte: [1]u8 = undefined;
        try t.expectEqual(1, try receiver.files[1].readPositionalAll(io, &byte, 0));
        byte[0] ^= 1;
        try receiver.files[1].writePositionalAll(io, &byte, 0);
    }
    {
        var receiver = try Receiver.open(a, io, dir, authority, binding, recipient.node, sealed, .{});
        defer receiver.deinit();
        try t.expect(receiver.next() == null);
        try t.expectError(error.InvalidSnapshot, receiver.finish(.{}));
        try receiver.discard();
        try receiver.discard();
        try t.expectError(error.FileNotFound, Dir.cwd().statFile(io, receiver.paths[0], .{}));
        try t.expectError(error.FileNotFound, Dir.cwd().statFile(io, receiver.paths[1], .{}));
    }
    // A cold owner cannot resume into an immutable donor alias or infer
    // a complete prefix from unbounded local lengths.
    const receiving = try binding.path(a, dir, .projection);
    defer a.free(receiving);
    try Dir.hardLink(.cwd(), projection, .cwd(), receiving, io, .{});
    try t.expectError(error.InvalidSnapshotStagingFile, Receiver.open(a, io, dir, authority, binding, recipient.node, sealed, .{}));
    try binding.cleanup(a, io, dir);
    try t.expectEqualDeep(manifest.projection, try wire.CohortFile.measure(io, projection));
    {
        const file = try private.create(io, .cwd(), receiving, .exclusive);
        defer file.close(io);
        try file.setLength(io, manifest.projection.bytes + 1);
    }
    try t.expectError(error.InvalidSnapshot, Receiver.open(a, io, dir, authority, binding, recipient.node, sealed, .{}));
    try binding.cleanup(a, io, dir);
}
