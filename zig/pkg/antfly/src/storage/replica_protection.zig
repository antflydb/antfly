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

//! Physical replica directory identities. Keep consensus-specific identities
//! distinct while sharing enrollment and read-only policy across WAL clients.
const std = @import("std");

pub const OwnerBuffer = [192]u8;
pub const Access = enum { provision, recover, retained };

/// A transfer key is scoped to one deployment, independent of which
/// consensus engine produced the checkpoint or is reopening its history.
pub fn transferScope(encoded: []const u8) ![16]u8 {
    var scope: [16]u8 = undefined;
    if (encoded.len != scope.len * 2) return error.InvalidConfiguration;
    _ = std.fmt.hexToBytes(&scope, encoded) catch return error.InvalidConfiguration;
    if (std.mem.allEqual(u8, &scope, 0)) return error.InvalidConfiguration;
    return scope;
}

/// Resolve the keyring and cohort together. Live apply and retained checkpoint
/// verification must agree on both the namespace and missing-setting rules.
pub const Backend = enum {
    raft,
    quepaxa,

    pub fn tableRoot(self: Backend, buffer: []u8, incarnation: u128) ![]const u8 {
        if (incarnation == 0) return error.InvalidReplicaEnrollment;
        var bytes: [16]u8 = undefined;
        std.mem.writeInt(u128, &bytes, incarnation, .little);
        return std.fmt.bufPrint(buffer, "antfly/{s}/table-root/v1/{s}", .{ @tagName(self), &std.fmt.bytesToHex(bytes, .lower) });
    }

    /// Sessions, tables and apply projections all use the live data backend,
    /// even when the host also serves groups from another consensus engine.
    /// Never silently ignore a local keyring for the wrong backend. Transfer
    /// keyrings remain independently addressable for retained history.
    const LocalStore = enum { primary, apply };

    fn localKeyring(self: Backend, comptime store: LocalStore, comptime lookup: anytype) !?[]const u8 {
        const suffix = switch (store) {
            .primary => "PRIMARY_KEYRING",
            .apply => "DATA_KEYRING",
        };
        const raft_ring = try lookup("ANTFLY_RAFT_" ++ suffix);
        const quepaxa_ring = try lookup("ANTFLY_QUEPAXA_" ++ suffix);
        if (self == .raft and quepaxa_ring != null) return error.InvalidConfiguration;
        if (self == .quepaxa and raft_ring != null) return error.InvalidConfiguration;
        return if (self == .raft) raft_ring else quepaxa_ring;
    }

    pub fn transfer(self: Backend, comptime lookup: anytype) !?Transfer {
        return Transfer.init(
            try lookup(if (self == .raft) "ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING" else "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"),
            try lookup(if (self == .raft) "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE" else "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"),
        );
    }

    /// Validate the entire live configuration before session recovery or
    /// table enrollment can mutate the replica root.
    pub fn live(self: Backend, comptime lookup: anytype) !LivePlan {
        const primary = try self.localKeyring(.primary, lookup);
        var plan: LivePlan = .{
            .backend = self,
            .primary = primary,
            .data = try self.dataPlan(if (self == .raft) primary else null, lookup),
        };
        if (try lookup("ANTFLY_RAFT_CHECKPOINT_ENTRIES")) |raw| {
            if (!plan.raftTransfer()) return error.InvalidConfiguration;
            const entries = std.fmt.parseInt(u64, raw, 10) catch return error.InvalidConfiguration;
            if (entries == 0) return error.InvalidConfiguration;
            plan.checkpoint_entries = entries;
        }
        return plan;
    }

    fn dataPlan(self: Backend, raft_primary: ?[]const u8, comptime lookup: anytype) !?DataPlan {
        return DataPlan.init(
            self,
            raft_primary,
            try self.localKeyring(.apply, lookup),
            try lookup("ANTFLY_RAFT_WAL_KEYRING"),
            try self.transfer(lookup),
        );
    }
};

const LivePlan = struct {
    backend: Backend,
    primary: ?[]const u8,
    data: ?DataPlan,
    checkpoint_entries: ?u64 = null,

    pub fn raftPrimary(self: LivePlan) bool {
        return self.backend == .raft and self.primary != null;
    }

    pub fn raftTransfer(self: LivePlan) bool {
        return self.raftPrimary() and self.data != null;
    }

    /// A protected native return spans the primary, projection, transfer
    /// and Raft journal. Never provision one owner under a partial policy.
    pub fn requireRaftReturnStaging(self: LivePlan) !void {
        if (self.primary == null and self.data == null) return;
        if (!self.raftTransfer() or self.data.?.raft_wal == null or self.data.?.apply_keyring == null)
            return error.UnsupportedRaftReturnHost;
    }
};

/// Recovery discovery, key binding and enrollment must agree on the physical
/// table identity. Aliases such as group-07 cannot share group-7's owner.
pub const TablePath = struct {
    group: u64,
    frozen: bool,

    const live_name = "table-db";
    const frozen_prefix = live_name ++ ".frozen-import-";
    pub const Marker = [frozen_prefix.len + 64 + ".enrolled".len]u8;

    /// A cancellation or snapshot capture needs a writer. Neither may
    /// initialize a missing DB or start background jobs during inspection.
    pub fn coldOptions(comptime Options: type, runtime: anytype, writable: bool) Options {
        var options: Options = .{
            .backend_runtime = runtime,
            .open_mode = if (writable) .writer else .query_readonly,
            .primary_only_readonly = !writable,
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .start_independent_maintenance = false,
        };
        options.primary_backend.lsm.backend.create_if_missing = false;
        return options;
    }

    pub fn enrollmentPresent(io: std.Io, group: std.Io.Dir, marker: []const u8) !bool {
        return try regularFile(io, group, marker) != null;
    }

    pub fn isEnrolled(io: std.Io, path: []const u8) !bool {
        var buffer: Marker = undefined;
        const marker = markerName(path, &buffer) orelse return false;
        const parent = std.fs.path.dirname(path) orelse return false;
        const group = std.Io.Dir.cwd().openDir(io, parent, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        defer group.close(io);
        return enrollmentPresent(io, group, marker);
    }

    pub fn coldRestoreDirectoryPresent(io: std.Io, path: []const u8, managed: bool) !bool {
        return coldDirectoryPresent(io, path, managed) catch |err| switch (err) {
            error.InitialChildPublicationChanged => error.RestoreStagingScopeChanged,
            else => err,
        };
    }

    /// A cold FK replica can have durable admission but no table yet. An
    /// enrollment marker rules out that case. Neither inspection nor
    /// cancellation may provision a key or fall back to a plaintext owner.
    pub fn coldDirectoryPresent(io: std.Io, path: []const u8, managed: bool) !bool {
        const parent = std.fs.path.dirname(path) orelse return error.InitialChildPublicationChanged;
        const group = std.Io.Dir.cwd().openDir(io, parent, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        defer group.close(io);
        var buffer: Marker = undefined;
        const enrolled = if (markerName(path, &buffer)) |name| try enrollmentPresent(io, group, name) else false;
        if (enrolled and !managed) return error.LsmDirectoryKeyRequired;
        const name = std.fs.path.basename(path);
        const stat = group.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return if (enrolled) error.LsmDirectoryKeyMissing else false,
            else => return err,
        };
        if (stat.kind != .directory) return error.InitialChildPublicationChanged;
        const dir = try group.openDir(io, name, .{ .follow_symlinks = false });
        defer dir.close(io);
        const has_key = try regularFile(io, dir, "directory.key") != null;
        if (managed and !has_key) return error.LsmDirectoryKeyMissing;
        if (has_key and !managed) return error.LsmDirectoryKeyRequired;
        return true;
    }

    pub fn groupId(component: []const u8) ?u64 {
        const prefix = "group-";
        if (!std.mem.startsWith(u8, component, prefix)) return null;
        const digits = component[prefix.len..];
        if (digits.len == 0 or digits[0] == '0') return null;
        for (digits) |digit| if (!std.ascii.isDigit(digit)) return null;
        return std.fmt.parseUnsigned(u64, digits, 10) catch null;
    }

    pub fn markerName(path: []const u8, buffer: *Marker) ?[]const u8 {
        const name = std.fs.path.basename(path);
        if (std.mem.eql(u8, name, live_name)) return "table-directory-key.enrolled";
        if (name.len != frozen_prefix.len + 64 or !std.mem.startsWith(u8, name, frozen_prefix)) return null;
        for (name[frozen_prefix.len..]) |c| switch (c) {
            '0'...'9', 'a'...'f' => {},
            else => return null,
        };
        return std.fmt.bufPrint(buffer, "{s}.enrolled", .{name}) catch unreachable;
    }

    pub fn resolve(root: []const u8, path: []const u8, expected_group: ?u64, frozen_import: ?[32]u8) !TablePath {
        const parent = std.fs.path.dirname(path) orelse return error.InvalidManagedApplyIdentity;
        const actual_root = std.fs.path.dirname(parent) orelse return error.InvalidManagedApplyIdentity;
        const group = groupId(std.fs.path.basename(parent)) orelse return error.InvalidManagedApplyIdentity;
        if (!std.mem.eql(u8, root, actual_root) or group != (expected_group orelse group)) return error.InvalidManagedApplyIdentity;
        const name = std.fs.path.basename(path);
        if (frozen_import) |digest| {
            if (!std.mem.startsWith(u8, name, frozen_prefix) or
                !std.mem.eql(u8, name[frozen_prefix.len..], &std.fmt.bytesToHex(digest, .lower))) return error.InvalidManagedApplyIdentity;
        } else if (!std.mem.eql(u8, name, live_name)) return error.InvalidManagedApplyIdentity;
        return .{ .group = group, .frozen = frozen_import != null };
    }
};

/// The mount supplies the live table owner. A frozen import becomes the
/// immutable base of that table and must use its own change journal.
/// These buffers must outlive the directory options pointing into them.
pub const TableScope = struct {
    primary: [64]u8,
    journal: [64]u8,
    frozen: [64]u8,

    fn derive(backend: Backend, comptime role: []const u8, owner: *const [64]u8) [64]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/");
        hash.update(@tagName(backend));
        hash.update("/" ++ role ++ "/v1\x00");
        hash.update(owner);
        return std.fmt.bytesToHex(hash.finalResult(), .lower);
    }

    pub fn bind(self: *TableScope, backend: Backend, mount: anytype, group: u64, frozen_import: bool, options: anytype) !void {
        if (group == 0) return error.InvalidManagedApplyIdentity;
        const primary = mount.table(group, &self.primary);
        self.frozen = derive(backend, "frozen-primary", &self.primary);
        self.journal = derive(backend, "change-journal", if (frozen_import) &self.frozen else &self.primary);
        var history = mount.root();
        history.owner = &self.frozen;
        var journal = mount.root();
        journal.owner = &self.journal;
        options.primary_backend.lsm.directory_key = if (frozen_import) history else primary;
        options.frozen_directory_key = history;
        options.change_journal_directory_key = journal;
    }
};

const Transfer = struct {
    keyring_path: []const u8,
    scope: [16]u8,

    fn init(path: ?[]const u8, encoded: ?[]const u8) !?Transfer {
        if (path == null and encoded == null) return null;
        const ring = path orelse return error.InvalidConfiguration;
        if (ring.len == 0) return error.InvalidConfiguration;
        return .{ .keyring_path = ring, .scope = try transferScope(encoded orelse return error.InvalidConfiguration) };
    }
};

/// Validate the complete plan before configuring a primary or creating the
/// physical WAL identity. QuePaxa permits transfer-only plaintext donors
/// during enrollment. Raft can protect its local primary alone.
const DataPlan = struct {
    apply_keyring: ?[]const u8,
    raft_wal: ?[]const u8,
    transfer: Transfer,

    fn init(backend: Backend, raft_primary: ?[]const u8, apply: ?[]const u8, wal: ?[]const u8, transfer: ?Transfer) !?DataPlan {
        if (backend == .quepaxa and (raft_primary != null or wal != null)) return error.InvalidConfiguration;
        if (apply == null and transfer == null and wal == null) return null;
        if (backend == .raft and (raft_primary == null or apply == null)) return error.InvalidConfiguration;
        return .{
            .apply_keyring = apply,
            .raft_wal = wal,
            .transfer = transfer orelse return error.InvalidConfiguration,
        };
    }
};

pub const Raft = struct {
    root_incarnation: u128,
    group: u64,
    node: u64,

    const namespace = "antfly/data-raft/wal/";
    const prefix = namespace ++ "v1/";

    pub fn encode(self: Raft, buffer: []u8) ![]const u8 {
        if (self.root_incarnation == 0 or self.group == 0 or self.node == 0) return error.InvalidReplicaEnrollment;
        var root: [16]u8 = undefined;
        std.mem.writeInt(u128, &root, self.root_incarnation, .little);
        return std.fmt.bufPrint(buffer, prefix ++ "{s}/{d}/{d}", .{
            &std.fmt.bytesToHex(root, .lower), self.group, self.node,
        });
    }

    /// Transfer inspection and rewrap accept exactly the identity that a
    /// provider could have emitted. Opaque historical labels remain read-only.
    pub fn parse(owner: []const u8) !Raft {
        if (!std.mem.startsWith(u8, owner, prefix)) return error.InvalidSnapshot;
        var parts = std.mem.splitScalar(u8, owner[prefix.len..], '/');
        const root = parts.first();
        if (root.len != 32) return error.InvalidSnapshot;
        var bytes: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&bytes, root) catch return error.InvalidSnapshot;
        const value: Raft = .{
            .root_incarnation = std.mem.readInt(u128, &bytes, .little),
            .group = std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidSnapshot, 10) catch return error.InvalidSnapshot,
            .node = std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidSnapshot, 10) catch return error.InvalidSnapshot,
        };
        var buffer: OwnerBuffer = undefined;
        const canonical = value.encode(&buffer) catch return error.InvalidSnapshot;
        if (!std.mem.eql(u8, canonical, owner)) return error.InvalidSnapshot;
        return value;
    }
};

/// Catalog journals and their apply projections share a voter identity
/// and keyring, but each role has its own authenticated directory owner.
pub const RaftCatalog = struct {
    group: u64,
    node: u64,

    pub const Owner = [96]u8;
    pub const Role = enum { wal, apply };
    const namespace = "antfly/metadata-raft/";

    pub fn encode(self: RaftCatalog, buffer: []u8, comptime role: Role) ![]const u8 {
        if (self.group == 0 or self.node == 0) return error.InvalidReplicaEnrollment;
        return std.fmt.bufPrint(buffer, namespace ++ @tagName(role) ++ "/v1/{d}/{d}", .{ self.group, self.node });
    }

    /// Only an unrelated namespace may fall through to a non-catalog policy.
    pub fn parseJournal(owner: []const u8) !?RaftCatalog {
        if (!std.mem.startsWith(u8, owner, namespace)) return null;
        const prefix = namespace ++ "wal/v1/";
        if (!std.mem.startsWith(u8, owner, prefix)) return error.InvalidReplicaEnrollment;
        var parts = std.mem.splitScalar(u8, owner[prefix.len..], '/');
        const identity: RaftCatalog = .{
            .group = std.fmt.parseUnsigned(u64, parts.first(), 10) catch return error.InvalidReplicaEnrollment,
            .node = std.fmt.parseUnsigned(u64, parts.next() orelse return error.InvalidReplicaEnrollment, 10) catch return error.InvalidReplicaEnrollment,
        };
        var buffer: Owner = undefined;
        if (!std.mem.eql(u8, owner, try identity.encode(&buffer, .wal))) return error.InvalidReplicaEnrollment;
        return identity;
    }
};

pub const QuePaxa = struct {
    incarnation: [32]u8,
    application: u64,
    group: u64,
    epoch: u64,
    node: u64,

    pub const Role = enum { wal, history, metadata };

    pub fn fromConfig(config: anytype) !QuePaxa {
        return .{
            .incarnation = config.incarnation orelse return error.InvalidReplicaEnrollment,
            .application = config.application,
            .group = config.group,
            .epoch = config.epoch,
            .node = config.node,
        };
    }

    fn namespace(role: Role) []const u8 {
        return switch (role) {
            .wal => "quepaxa-wal/",
            .history => "quepaxa-history-archive/",
            .metadata => "quepaxa-metadata/",
        };
    }

    pub fn encode(self: QuePaxa, buffer: []u8, role: Role) ![]const u8 {
        // Application zero is a valid opaque, ordered QuePaxa log.
        if (self.group == 0 or self.epoch == 0 or self.node == 0) return error.InvalidReplicaEnrollment;
        return std.fmt.bufPrint(buffer, "{s}{s}/{d}/{d}/{d}/{d}", .{
            namespace(role), &std.fmt.bytesToHex(self.incarnation, .lower), self.application, self.group, self.epoch, self.node,
        });
    }
};

fn regularFile(io: std.Io, dir: std.Io.Dir, name: []const u8) !?std.Io.File.Stat {
    const st = dir.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    if (st.kind != .file) return error.InvalidReplicaEnrollment;
    return st;
}

pub const Journal = union(enum) {
    raft: Raft,
    quepaxa: QuePaxa,
    history: QuePaxa,

    pub const Enrollment = struct {
        key: std.Io.File.Stat,
        marker: std.Io.File.Stat,
    };

    /// Inspect under the replica lock before admitting an existing journal.
    /// Only provisioning can resume the interval between envelope and marker
    /// publication. Neither half alone authorizes retained plaintext fallback.
    /// The LSM open still authenticates both files and admits the manifest.
    pub fn enrollment(io: std.Io, dir: std.Io.Dir, access: Access) !?Enrollment {
        const key = try regularFile(io, dir, "directory.key");
        const marker = try regularFile(io, dir, "wal.protection") orelse {
            if (key != null and access != .provision) return error.InvalidReplicaEnrollment;
            return null;
        };
        return .{ .key = key orelse return error.InvalidReplicaEnrollment, .marker = marker };
    }

    pub fn isEnrolled(io: std.Io, path: []const u8, access: Access) !bool {
        const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
        defer dir.close(io);
        return try enrollment(io, dir, access) != null;
    }

    /// Inspect both writer paths before WAL.open. A new QuePaxa journal
    /// may not have a directory yet. Never treat a missing recovery root
    /// or a half-published envelope as a request to provision a writer.
    /// A false result describes the files only, not permission to remove
    /// the binding. LSM still authenticates the manifest under its lease.
    pub fn inspectWriter(io: std.Io, path: []const u8, options: anytype) !bool {
        const keys = options.directory_keyring;
        if (keys == null) try rejectIndependentKeys(options);
        const provision = if (keys) |binding| binding.create_if_missing else false;
        const enrolled = isEnrolled(io, path, if (provision) .provision else .recover) catch |err| switch (err) {
            error.FileNotFound => if (keys == null or provision) return false else return err,
            else => return err,
        };
        if (keys == null and enrolled) return error.LsmDirectoryKeyRequired;
        return enrolled;
    }

    pub fn forQuePaxa(config: anytype, comptime role: QuePaxa.Role) !Journal {
        const identity = try QuePaxa.fromConfig(config);
        return switch (role) {
            .wal => .{ .quepaxa = identity },
            .history => .{ .history = identity },
            .metadata => @compileError("a projection cannot own a journal"),
        };
    }

    /// Explicit policy bindings can bypass bind(). Keep opaque policy labels
    /// usable, but never reinterpret a reserved owner in a different domain.
    pub fn validateRaftWriter(options: anytype, root: []const u8) !void {
        try validateBoundWriter(options);
        const owner = options.directory_keyring.?.owner;
        inline for (std.meta.tags(QuePaxa.Role)) |role| {
            if (std.mem.startsWith(u8, owner, QuePaxa.namespace(role))) return error.InvalidReplicaEnrollment;
        }
        if (try RaftCatalog.parseJournal(owner)) |catalog| return validateVoterRoot(root, catalog.group, catalog.node);
        if (!std.mem.startsWith(u8, owner, Raft.namespace)) return;
        const identity = Raft.parse(owner) catch return error.InvalidReplicaEnrollment;
        try validateVoterRoot(root, identity.group, identity.node);
    }

    fn validateVoterRoot(root: []const u8, group_id: u64, node_id: u64) !void {
        const parent = std.fs.path.dirname(root) orelse return error.InvalidReplicaEnrollment;
        var group: [32]u8 = undefined;
        var node: [32]u8 = undefined;
        if (!std.mem.eql(u8, std.fs.path.basename(parent), try std.fmt.bufPrint(&group, "group-{d}", .{group_id})) or
            !std.mem.eql(u8, std.fs.path.basename(root), try std.fmt.bufPrint(&node, "node-{d}", .{node_id})))
            return error.InvalidReplicaEnrollment;
    }

    fn validateOptions(options: anytype, keyring: []const u8, access: Access) !void {
        if (keyring.len == 0 or options.no_sync or options.resolvedBackend() != .lsm or
            (options.read_only and access != .retained)) return error.InvalidConfiguration;
        try rejectIndependentKeys(options);
    }

    /// A physical LSM key alone cannot authenticate the replica's external
    /// checkpoint files. Only the journal binding covers both storage paths.
    fn rejectIndependentKeys(options: anytype) !void {
        if (@hasField(@TypeOf(options.*), "lsm_options") and
            (options.lsm_options.directory_key != null or options.lsm_options.wal_protection != null))
            return error.InvalidConfiguration;
    }

    /// Policy-bound replicas may enter with an opaque owner and an existing
    /// binding. Require the same durability and key-source rules as bind()
    /// before creating a writer lease or any snapshot directories.
    pub fn validateBoundWriter(options: anytype) !void {
        const keys = options.directory_keyring orelse return error.InvalidConfiguration;
        if (keys.owner.len == 0) return error.InvalidReplicaEnrollment;
        try validateOptions(options, keys.keyring_path, if (keys.create_if_missing) .provision else .recover);
    }

    /// A catalog-controlled replica uses the resolved consensus owner digest
    /// instead of a path label. Keep its wrapping pin through checkpoint seeding
    /// and cold recovery. Both flows borrow the resolved identity until open.
    pub fn bindPolicy(options: anytype, owner: *const [64]u8, keyring: []const u8, access: Access, wrapping_key_id: ?[]const u8) !void {
        for (owner) |digit| switch (digit) {
            '0'...'9', 'a'...'f' => {},
            else => return error.InvalidReplicaEnrollment,
        };
        try validateUnbound(options, keyring, access);
        install(options, owner, keyring, access);
        options.directory_keyring.?.wrapping_key_id = wrapping_key_id;
    }

    pub fn bindCatalog(options: anytype, buffer: *RaftCatalog.Owner, catalog: RaftCatalog, keyring: []const u8, provision: bool) !void {
        const access: Access = if (provision) .provision else .recover;
        try validateUnbound(options, keyring, access);
        install(options, try catalog.encode(buffer, .wal), keyring, access);
    }

    fn validateUnbound(options: anytype, keyring: []const u8, access: Access) !void {
        if (options.directory_keyring != null) return error.InvalidConfiguration;
        try validateOptions(options, keyring, access);
    }

    fn install(options: anytype, owner: []const u8, keyring: []const u8, access: Access) void {
        options.read_only = access == .retained;
        options.directory_keyring = .{ .owner = owner, .keyring_path = keyring, .create_if_missing = access == .provision };
    }

    /// The caller retains the owner buffer until open returns. Both the
    /// native and opaque WAL implementations copy key options at open.
    pub fn bind(self: Journal, options: anytype, buffer: *OwnerBuffer, keyring: []const u8, access: Access) !void {
        // A failed rebind must not overwrite the borrowed owner in buffer.
        try validateUnbound(options, keyring, access);
        const owner = switch (self) {
            .raft => |identity| try identity.encode(buffer),
            .quepaxa => |identity| try identity.encode(buffer, .wal),
            .history => |identity| try identity.encode(buffer, .history),
        };
        install(options, owner, keyring, access);
    }
};

/// Catalog and agent projections have distinct directory owners. Raft shares
/// the catalog journal's wrapping policy. QuePaxa selects its own metadata
/// keyring independently of its journal. The caller owns the buffer until open.
pub const MetadataProjection = union(Backend) {
    raft: RaftCatalog,
    quepaxa: QuePaxa,

    pub fn inheritCatalog(options: anytype, buffer: *OwnerBuffer, wal: anytype) !void {
        const keys = wal.directory_keyring orelse return;
        const catalog = try RaftCatalog.parseJournal(keys.owner) orelse return;
        // The host may open the projection before its first journal.
        try Journal.validateBoundWriter(wal);
        const projection: MetadataProjection = .{ .raft = catalog };
        try projection.bindProjection(options, buffer, keys.keyring_path, keys.create_if_missing, keys.wrapping_key_id);
    }

    pub fn bindProjection(self: MetadataProjection, options: anytype, buffer: *OwnerBuffer, keyring: []const u8, provision: bool, wrapping_key_id: ?[]const u8) !void {
        if (options.directory_keyring != null or options.borrowed_store != null or options.no_sync or
            keyring.len == 0 or (options.read_only and provision)) return error.InvalidConfiguration;
        const owner = switch (self) {
            .raft => |catalog| try catalog.encode(buffer, .apply),
            .quepaxa => |replica| try replica.encode(buffer, .metadata),
        };
        options.directory_keyring = .{ .owner = owner, .keyring_path = keyring, .create_if_missing = provision, .wrapping_key_id = wrapping_key_id };
    }
};

test "replica protection admits catalog and agent projections before opening storage" {
    const Options = struct {
        directory_keyring: ?struct { owner: []const u8, keyring_path: []const u8, create_if_missing: bool, wrapping_key_id: ?[]const u8 = null } = null,
        borrowed_store: ?u8 = null,
        no_sync: bool = false,
        read_only: bool = false,
        fn resolvedBackend(_: @This()) enum { lsm } {
            return .lsm;
        }
    };
    const catalog: RaftCatalog = .{ .group = 42, .node = 3 };
    const agent: MetadataProjection = .{ .quepaxa = .{ .incarnation = @splat(0xab), .group = 42, .node = 3, .epoch = 1, .application = 8 } };
    var buffer: OwnerBuffer = undefined;
    var owner: RaftCatalog.Owner = undefined;
    for ([_]Access{ .provision, .recover, .retained }) |mode| {
        var wal = Options{};
        try Journal.bindCatalog(&wal, &owner, catalog, "catalog-keys", mode == .provision);
        wal.directory_keyring.?.wrapping_key_id = "catalog-pin";
        var options = Options{ .read_only = mode == .retained };
        try MetadataProjection.inheritCatalog(&options, &buffer, &wal);
        try std.testing.expectEqualStrings("antfly/metadata-raft/apply/v1/42/3", options.directory_keyring.?.owner);
        try std.testing.expectEqualStrings("catalog-keys", options.directory_keyring.?.keyring_path);
        try std.testing.expectEqual(mode == .provision, options.directory_keyring.?.create_if_missing);
        try std.testing.expectError(error.InvalidConfiguration, agent.bindProjection(&options, &buffer, "agent-keys", false, null));
        try std.testing.expectEqualStrings("catalog-pin", options.directory_keyring.?.wrapping_key_id.?);
        try std.testing.expectEqualStrings("antfly/metadata-raft/apply/v1/42/3", options.directory_keyring.?.owner);
        options.directory_keyring = null;
        try agent.bindProjection(&options, &buffer, "agent-keys", mode == .provision, null);
        try std.testing.expect(options.directory_keyring.?.wrapping_key_id == null);
        try std.testing.expectEqualStrings("quepaxa-metadata/abababababababababababababababababababababababababababababababab/8/42/1/3", options.directory_keyring.?.owner);
        try std.testing.expectEqualStrings("agent-keys", options.directory_keyring.?.keyring_path);
        try std.testing.expectEqual(mode == .provision, options.directory_keyring.?.create_if_missing);
        try std.testing.expectEqual(mode == .retained, options.read_only);
        try std.testing.expectError(error.InvalidConfiguration, MetadataProjection.inheritCatalog(&options, &buffer, &wal));
    }
    var wal = Options{};
    try Journal.bindCatalog(&wal, &owner, catalog, "catalog-keys", true);
    for ([_]Options{ .{ .no_sync = true }, .{ .borrowed_store = 1 }, .{ .read_only = true } }) |invalid| {
        var options = invalid;
        try std.testing.expectError(error.InvalidConfiguration, MetadataProjection.inheritCatalog(&options, &buffer, &wal));
        try std.testing.expectError(error.InvalidConfiguration, agent.bindProjection(&options, &buffer, "agent-keys", true, null));
        try std.testing.expect(options.directory_keyring == null);
    }
    var options = Options{};
    wal.no_sync = true;
    try std.testing.expectError(error.InvalidConfiguration, MetadataProjection.inheritCatalog(&options, &buffer, &wal));
    wal.directory_keyring.?.owner = "opaque-policy";
    try MetadataProjection.inheritCatalog(&options, &buffer, &wal);
    try std.testing.expect(options.directory_keyring == null);
}

test "replica protection distinguishes interrupted enrollment from immutable plaintext history" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", std.testing.allocator);
    defer std.testing.allocator.free(path);
    const modes = [_]Access{ .provision, .recover, .retained };
    for (modes) |mode| try std.testing.expect(!try Journal.isEnrolled(io, path, mode));
    const plaintext = .{ .directory_keyring = @as(?struct { create_if_missing: bool }, null) };
    try std.testing.expect(!try Journal.inspectWriter(io, path, &plaintext));

    try tmp.dir.writeFile(io, .{ .sub_path = "directory.key", .data = "envelope" });
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.inspectWriter(io, path, &plaintext));
    try std.testing.expect(try Journal.enrollment(io, tmp.dir, .provision) == null);
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.enrollment(io, tmp.dir, .recover));
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.enrollment(io, tmp.dir, .retained));
    try tmp.dir.writeFile(io, .{ .sub_path = "wal.protection", .data = "tag" });
    try std.testing.expectError(error.LsmDirectoryKeyRequired, Journal.inspectWriter(io, path, &plaintext));
    for (modes) |mode| {
        try std.testing.expect(try Journal.isEnrolled(io, path, mode));
        const files = (try Journal.enrollment(io, tmp.dir, mode)).?;
        try std.testing.expectEqual(8, files.key.size);
        try std.testing.expectEqual(3, files.marker.size);
    }
    try tmp.dir.deleteFile(io, "directory.key");
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.inspectWriter(io, path, &plaintext));
    for (modes) |mode| try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.enrollment(io, tmp.dir, mode));
    try tmp.dir.createDir(io, "directory.key", .default_dir);
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.enrollment(io, tmp.dir, .provision));
}

test "replica protection shares writer enrollment across provisioning and rejoin" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fs.path.join(alloc, &.{ root, "journal" });
    defer alloc.free(path);
    const Options = struct { directory_keyring: ?struct { create_if_missing: bool } = null };
    const provision = Options{ .directory_keyring = .{ .create_if_missing = true } };
    const recover = Options{ .directory_keyring = .{ .create_if_missing = false } };

    try std.testing.expect(!try Journal.inspectWriter(io, path, &provision));
    try std.testing.expectError(error.FileNotFound, Journal.inspectWriter(io, path, &recover));
    try tmp.dir.createDir(io, "journal", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "journal/directory.key", .data = "envelope" });
    try std.testing.expect(!try Journal.inspectWriter(io, path, &provision));
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.inspectWriter(io, path, &recover));
    try tmp.dir.createDir(io, "journal/wal.protection", .default_dir);
    for ([_]Options{ provision, recover }) |options| {
        try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.inspectWriter(io, path, &options));
    }
    try tmp.dir.deleteDir(io, "journal/wal.protection");
    try tmp.dir.writeFile(io, .{ .sub_path = "journal/wal.protection", .data = "tag" });
    try std.testing.expect(try Journal.inspectWriter(io, path, &recover));
    try std.testing.expect(try Journal.inspectWriter(io, path, &provision));
}

test "replica protection rejects dangling and redirected enrollment files" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.symLink(io, "missing", "wal.protection", .{});
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.enrollment(io, tmp.dir, .retained));
    try tmp.dir.deleteFile(io, "wal.protection");
    try tmp.dir.writeFile(io, .{ .sub_path = "wal.protection", .data = "tag" });
    try tmp.dir.symLink(io, "wal.protection", "directory.key", .{});
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.enrollment(io, tmp.dir, .provision));
}

test "replica protection canonical Raft owner binds snapshot and WAL to little-endian incarnation" {
    const identity: Raft = .{ .root_incarnation = 0x01ab, .group = 42, .node = 3 };
    const prefix = "antfly/data-raft/wal/v1/ab010000000000000000000000000000/";
    var buffer: OwnerBuffer = undefined;
    try std.testing.expectEqualStrings(prefix ++ "42/3", try identity.encode(&buffer));
    try std.testing.expectEqual(identity, try Raft.parse(prefix ++ "42/3"));
    for ([_][]const u8{ prefix ++ "42/03", prefix ++ "0/3", prefix ++ "42/3/4", prefix ++ "42/0", "antfly/data-raft/wal/v1/AB010000000000000000000000000000/42/3", "antfly/data-raft/wal/v1/00000000000000000000000000000000/42/3" }) |bad|
        try std.testing.expectError(error.InvalidSnapshot, Raft.parse(bad));
}

test "replica protection shared WAL admission distinguishes recovery and retained history" {
    const Options = struct {
        directory_keyring: ?struct { owner: []const u8, keyring_path: []const u8, create_if_missing: bool } = null,
        no_sync: bool = false,
        read_only: bool = false,
        fn resolvedBackend(_: @This()) enum { lsm } {
            return .lsm;
        }
    };
    const qp = try QuePaxa.fromConfig(.{ .incarnation = @as(?[32]u8, @splat(0xab)), .group = 42, .node = 3, .epoch = 1, .application = 8 });
    const suffix = "/" ++ "abababababababababababababababababababababababababababababababab" ++ "/8/42/1/3";
    var buffer: OwnerBuffer = undefined;
    try std.testing.expectEqualStrings("quepaxa-metadata" ++ suffix, try qp.encode(&buffer, .metadata));
    for ([_]Journal{ .{ .raft = .{ .root_incarnation = 1, .group = 42, .node = 3 } }, .{ .quepaxa = qp }, .{ .history = qp } }, [_][]const u8{ "antfly/data-raft/wal/v1/01000000000000000000000000000000/42/3", "quepaxa-wal" ++ suffix, "quepaxa-history-archive" ++ suffix }) |journal, expected| {
        for ([_]Access{ .provision, .recover, .retained }) |mode| {
            var options = Options{};
            try journal.bind(&options, &buffer, "keys", mode);
            try std.testing.expectEqualStrings(expected, options.directory_keyring.?.owner);
            try std.testing.expectEqual(mode == .provision, options.directory_keyring.?.create_if_missing);
            try std.testing.expectEqual(mode == .retained, options.read_only);
            if (mode == .retained) {
                try std.testing.expectError(error.InvalidConfiguration, Journal.validateBoundWriter(&options));
            } else {
                try Journal.validateBoundWriter(&options);
            }
            try std.testing.expectError(error.InvalidConfiguration, journal.bind(&options, &buffer, "other", mode));
        }
        const NativeOptions = struct {
            directory_keyring: @TypeOf((Options{}).directory_keyring) = null,
            no_sync: bool = false,
            read_only: bool = false,
            lsm_options: struct { directory_key: ?u8 = null, wal_protection: ?u8 = null } = .{},
            fn resolvedBackend(_: @This()) enum { lsm } {
                return .lsm;
            }
        };
        var native = NativeOptions{};
        native.lsm_options.directory_key = 1;
        try std.testing.expectError(error.InvalidConfiguration, Journal.inspectWriter(std.testing.io, "unused", &native));
        try std.testing.expectError(error.InvalidConfiguration, journal.bind(&native, &buffer, "keys", .retained));
        native.lsm_options = .{ .wal_protection = 1 };
        try std.testing.expectError(error.InvalidConfiguration, Journal.inspectWriter(std.testing.io, "unused", &native));
        try std.testing.expectError(error.InvalidConfiguration, journal.bind(&native, &buffer, "keys", .retained));
        try std.testing.expect(native.directory_keyring == null and !native.read_only);
        native.lsm_options = .{};
        try journal.bind(&native, &buffer, "keys", .retained);
        try std.testing.expect(native.read_only and !native.directory_keyring.?.create_if_missing);
        try std.testing.expectEqualStrings(expected, native.directory_keyring.?.owner);

        var invalid = Options{ .no_sync = true };
        try std.testing.expectError(error.InvalidConfiguration, journal.bind(&invalid, &buffer, "keys", .provision));
        try std.testing.expect(invalid.directory_keyring == null);
    }
}

test "replica protection policy owners share WAL admission and preserve the rotation pin" {
    const Options = struct {
        directory_keyring: ?struct { owner: []const u8, keyring_path: []const u8, create_if_missing: bool, wrapping_key_id: ?[]const u8 = null } = null,
        no_sync: bool = false,
        read_only: bool = false,
        fn resolvedBackend(_: @This()) enum { lsm } {
            return .lsm;
        }
    };
    const owner: [64]u8 = @splat('b');
    for ([_]Access{ .provision, .recover, .retained }) |access| {
        var options = Options{};
        try Journal.bindPolicy(&options, &owner, "keys", access, "rotated");
        const keys = options.directory_keyring.?;
        try std.testing.expectEqualStrings(&owner, keys.owner);
        try std.testing.expectEqualStrings("rotated", keys.wrapping_key_id.?);
        try std.testing.expectEqual(access == .provision, keys.create_if_missing);
        try std.testing.expectEqual(access == .retained, options.read_only);
        if (access != .retained) try Journal.validateRaftWriter(&options, "staging");
        try std.testing.expectError(error.InvalidConfiguration, Journal.bindPolicy(&options, &owner, "other", .provision, null));
        try std.testing.expectEqualStrings("rotated", options.directory_keyring.?.wrapping_key_id.?);
    }
    var invalid: [64]u8 = owner;
    invalid[63] = 'A';
    var options = Options{};
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.bindPolicy(&options, &invalid, "keys", .retained, null));
    try std.testing.expectError(error.InvalidConfiguration, Journal.bindPolicy(&options, &owner, "", .recover, null));
    options.no_sync = true;
    try std.testing.expectError(error.InvalidConfiguration, Journal.bindPolicy(&options, &owner, "keys", .provision, null));
    try std.testing.expect(options.directory_keyring == null and !options.read_only);
}

test "replica protection Raft catalog owner round trips without role or voter aliases" {
    const catalog: RaftCatalog = .{ .group = 9223372036854775809, .node = 3 };
    var buffer: RaftCatalog.Owner = undefined;
    const owner = try catalog.encode(&buffer, .wal);
    try std.testing.expectEqualStrings("antfly/metadata-raft/wal/v1/9223372036854775809/3", owner);
    const parsed = (try RaftCatalog.parseJournal(owner)).?;
    try std.testing.expectEqual(catalog, parsed);
    const projection = try parsed.encode(&buffer, .apply);
    try std.testing.expectEqualStrings("antfly/metadata-raft/apply/v1/9223372036854775809/3", projection);
    try std.testing.expectError(error.InvalidReplicaEnrollment, RaftCatalog.parseJournal(projection));
    try std.testing.expect(try RaftCatalog.parseJournal("opaque-policy-owner") == null);
    for ([_][]const u8{
        "wal/v2/42/3",                   "other/v1/42/3",                  "wal/v1/42",    "wal/v1/42/3/",
        "wal/v1/0/3",                    "wal/v1/42/0",                    "wal/v1/042/3", "wal/v1/42/03",
        "wal/v1/18446744073709551616/3", "wal/v1/42/18446744073709551616",
    }) |suffix| {
        const invalid = try std.fmt.bufPrint(&buffer, "antfly/metadata-raft/{s}", .{suffix});
        try std.testing.expectError(error.InvalidReplicaEnrollment, RaftCatalog.parseJournal(invalid));
    }
}

test "replica protection reserved WAL owners cannot move between backends or voter roots" {
    const Options = struct {
        directory_keyring: ?struct { owner: []const u8, keyring_path: []const u8, create_if_missing: bool } = null,
        no_sync: bool = false,
        read_only: bool = false,
        fn resolvedBackend(_: @This()) enum { lsm } {
            return .lsm;
        }
    };
    const root = "data/group-42/node-3";
    const journal: Journal = .{ .raft = .{ .root_incarnation = 1, .group = 42, .node = 3 } };
    var buffer: OwnerBuffer = undefined;
    var options = Options{};
    try journal.bind(&options, &buffer, "ring", .recover);
    const catalog: RaftCatalog = .{ .group = 42, .node = 3 };
    var catalog_buffer: RaftCatalog.Owner = undefined;
    for ([_][]const u8{ options.directory_keyring.?.owner, try catalog.encode(&catalog_buffer, .wal) }) |owner| {
        options.directory_keyring.?.owner = owner;
        try Journal.validateRaftWriter(&options, root);
        for ([_][]const u8{ "data/group-41/node-3", "data/group-42/node-4", "group-42/replica-3" }) |bad| {
            try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.validateRaftWriter(&options, bad));
        }
    }
    options.directory_keyring.?.owner = "antfly/data-raft/wal/v1/malformed";
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.validateRaftWriter(&options, root));
    options.directory_keyring.?.owner = try catalog.encode(&buffer, .apply);
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.validateRaftWriter(&options, root));
    options.directory_keyring.?.owner = "opaque-policy-owner";
    try Journal.validateRaftWriter(&options, root);
    const config = .{ .incarnation = @as(?[32]u8, @splat(0xab)), .group = 42, .node = 3, .epoch = 1, .application = 8 };
    inline for ([_]QuePaxa.Role{ .wal, .history }) |role| {
        const qp = try Journal.forQuePaxa(config, role);
        options = .{};
        try qp.bind(&options, &buffer, "ring", .provision);
        try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.validateRaftWriter(&options, root));
    }
    options.directory_keyring.?.owner = try (try QuePaxa.fromConfig(config)).encode(&buffer, .metadata);
    try std.testing.expectError(error.InvalidReplicaEnrollment, Journal.validateRaftWriter(&options, root));
}

test "replica protection requires an explicit nonzero deployment scope for checkpoint recovery" {
    const scope = try transferScope("0123456789abcdef0123456789abcdef");
    try std.testing.expectEqualStrings("0123456789abcdef0123456789abcdef", &std.fmt.bytesToHex(scope, .lower));
    try std.testing.expectError(error.InvalidConfiguration, transferScope("00000000000000000000000000000000"));
    try std.testing.expectError(error.InvalidConfiguration, transferScope("0123456789abcdef"));
    try std.testing.expectError(error.InvalidConfiguration, transferScope("0123456789abcdef0123456789abcdeg"));
}

test "replica protection admits complete data plans and transfer-only QuePaxa donors" {
    const encoded = "0123456789abcdef0123456789abcdef";
    const transfer = try Transfer.init("snapshot", encoded);
    try std.testing.expect(try Transfer.init(null, null) == null);
    try std.testing.expectError(error.InvalidConfiguration, Transfer.init(null, encoded));
    try std.testing.expectError(error.InvalidConfiguration, Transfer.init("snapshot", null));
    try std.testing.expectError(error.InvalidConfiguration, Transfer.init("", encoded));

    for ([_]Backend{ .raft, .quepaxa }) |backend| {
        try std.testing.expect(try DataPlan.init(backend, null, null, null, null) == null);
        try std.testing.expectError(error.InvalidConfiguration, DataPlan.init(backend, null, "apply", null, null));
    }
    try std.testing.expect(try DataPlan.init(.raft, "primary", null, null, null) == null);
    try std.testing.expectError(error.InvalidConfiguration, DataPlan.init(.raft, null, "apply", "wal", transfer));
    try std.testing.expectError(error.InvalidConfiguration, DataPlan.init(.raft, "primary", null, "wal", transfer));
    try std.testing.expectError(error.InvalidConfiguration, DataPlan.init(.raft, "primary", "apply", "wal", null));
    const raft = (try DataPlan.init(.raft, "primary", "apply", "wal", transfer)).?;
    try std.testing.expectEqualStrings("wal", raft.raft_wal.?);
    try std.testing.expectEqualStrings("apply", raft.apply_keyring.?);
    try std.testing.expectError(error.InvalidConfiguration, DataPlan.init(.quepaxa, null, "apply", "wal", transfer));
    try std.testing.expectError(error.InvalidConfiguration, DataPlan.init(.quepaxa, "primary", null, null, null));
    const donor = (try DataPlan.init(.quepaxa, null, null, null, transfer)).?;
    const voter = (try DataPlan.init(.quepaxa, null, "local", null, transfer)).?;
    try std.testing.expect(donor.apply_keyring == null and donor.raft_wal == null);
    try std.testing.expectEqualStrings("local", voter.apply_keyring.?);
    try std.testing.expectEqual(raft.transfer.scope, donor.transfer.scope);
    try std.testing.expectEqualStrings("snapshot", voter.transfer.keyring_path);
}

test "replica protection keeps live and retained transfer namespaces aligned" {
    const Env = struct {
        fn lookup(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE")) return "01010101010101010101010101010101";
            if (std.mem.eql(u8, name, "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE")) return "02020202020202020202020202020202";
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING")) return "raft";
            if (std.mem.eql(u8, name, "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING")) return "quepaxa";
            return error.UnexpectedSetting;
        }

        fn donorLookup(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_WAL_KEYRING") or std.mem.endsWith(u8, name, "_DATA_KEYRING")) return null;
            return lookup(name);
        }

        fn voter(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_DATA_KEYRING")) return "apply";
            return donorLookup(name);
        }
    };
    const raft = (try Backend.raft.dataPlan("primary", Env.voter)).?.transfer;
    const donor = (try Backend.quepaxa.dataPlan(null, Env.donorLookup)).?;
    const retained = (try Backend.quepaxa.transfer(Env.lookup)).?;
    try std.testing.expectEqualStrings("raft", raft.keyring_path);
    try std.testing.expectEqual(@as([16]u8, @splat(1)), raft.scope);
    try std.testing.expectEqualStrings("quepaxa", retained.keyring_path);
    try std.testing.expectEqual(@as([16]u8, @splat(2)), retained.scope);
    try std.testing.expectEqual(retained.scope, donor.transfer.scope);
    try std.testing.expectEqualStrings(retained.keyring_path, donor.transfer.keyring_path);
    try std.testing.expect(donor.apply_keyring == null);
}

test "replica protection keeps live and imported table key domains distinct" {
    const Key = struct { owner: []const u8 };
    const Mount = struct {
        pub fn root(_: @This()) Key {
            return .{ .owner = "root" };
        }

        pub fn table(_: @This(), group: u64, out: *[64]u8) Key {
            std.debug.assert(group == 7);
            out.* = @splat('a');
            return .{ .owner = out };
        }
    };
    var options: struct {
        primary_backend: struct { lsm: struct { directory_key: ?Key = null } = .{} } = .{},
        frozen_directory_key: ?Key = null,
        change_journal_directory_key: ?Key = null,
    } = .{};
    var root: [80]u8 = undefined;
    try std.testing.expectError(error.InvalidReplicaEnrollment, Backend.raft.tableRoot(&root, 0));
    var scope: TableScope = undefined;
    try std.testing.expectError(error.InvalidManagedApplyIdentity, scope.bind(.raft, Mount{}, 0, false, &options));
    for ([_]Backend{ .raft, .quepaxa }) |backend| {
        const raft = backend == .raft;
        try std.testing.expectEqualStrings(if (raft) "antfly/raft/table-root/v1/01000000000000000000000000000000" else "antfly/quepaxa/table-root/v1/01000000000000000000000000000000", try backend.tableRoot(&root, 1));
        try scope.bind(backend, Mount{}, 7, false, &options);
        try std.testing.expectEqualStrings(&scope.primary, options.primary_backend.lsm.directory_key.?.owner);
        try std.testing.expectEqualStrings(if (raft) "2d6a0a2207edbff8e72c57ffa14ee14145625739db60cce2b7aebf754cebb3c4" else "b6cca34ee5a4653e7c8dd341d0532af25689e23f7702b97afd877b3aff454476", options.frozen_directory_key.?.owner);
        try std.testing.expectEqualStrings(if (raft) "b11c94af3d2a8e2484852abf2e61e7fa15f01adcc787e2cd522a18ef0306fbcd" else "2792df1a4444e2b37dd09a0d623e5ae2efe3c7f853585a82bf2f62f345f36fb9", options.change_journal_directory_key.?.owner);
        try scope.bind(backend, Mount{}, 7, true, &options);
        try std.testing.expectEqualStrings(&scope.frozen, options.primary_backend.lsm.directory_key.?.owner);
        try std.testing.expectEqualStrings(if (raft) "0b5cf2e52797e92b3a18e6fc4c4c6ecc02292d30649ea5a65e466c6d624c5039" else "9785dc25f634396c62f782390439b37af4cd60d8821b7eb908f0666a101eb310", options.change_journal_directory_key.?.owner);
    }
}

test "replica protection uses one canonical group for discovery and table enrollment" {
    const live = "root/group-7/table-db";
    const frozen = live ++ ".frozen-import-" ++ "abababababababababababababababababababababababababababababababab";
    var marker: TablePath.Marker = undefined;
    try std.testing.expectEqual(TablePath{ .group = 7, .frozen = false }, try TablePath.resolve("root", live, null, null));
    try std.testing.expectEqual(TablePath{ .group = 7, .frozen = true }, try TablePath.resolve("root", frozen, 7, @as([32]u8, @splat(0xab))));
    try std.testing.expectEqualStrings("table-directory-key.enrolled", TablePath.markerName(live, &marker).?);
    try std.testing.expectEqualStrings("table-db.frozen-import-" ++ "abababababababababababababababababababababababababababababababab" ++ ".enrolled", TablePath.markerName(frozen, &marker).?);
    try std.testing.expect(TablePath.markerName(live ++ ".frozen-import-" ++ "ABABABABABABABABABABABABABABABABABABABABABABABABABABABABABABABAB", &marker) == null);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, TablePath.resolve("other", live, 7, null));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, TablePath.resolve("root", live, 8, null));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, TablePath.resolve("root", frozen, 7, null));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, TablePath.resolve("root", frozen, 7, @as([32]u8, @splat(0xac))));
    inline for (.{ "group-", "group-0", "group-07", "group-+7", "group-7_0", "group-18446744073709551616", "other-7" }) |name| {
        try std.testing.expect(TablePath.groupId(name) == null);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, TablePath.resolve("root", "root/" ++ name ++ "/table-db", null, null));
    }
}

test "replica protection binds sessions, tables and apply projections only to the active backend" {
    inline for (.{ Backend.raft, Backend.quepaxa }) |backend| {
        inline for (.{ Backend.LocalStore.primary, Backend.LocalStore.apply }) |store| {
            const Env = struct {
                const suffix = if (store == .primary) "PRIMARY_KEYRING" else "DATA_KEYRING";
                const active = if (backend == .raft) "ANTFLY_RAFT_" else "ANTFLY_QUEPAXA_";
                const inactive = if (backend == .raft) "ANTFLY_QUEPAXA_" else "ANTFLY_RAFT_";

                fn empty(_: [:0]const u8) !?[]const u8 {
                    return null;
                }

                fn correct(name: [:0]const u8) !?[]const u8 {
                    return if (std.mem.eql(u8, name, active ++ suffix)) "ring" else null;
                }

                fn wrong(name: [:0]const u8) !?[]const u8 {
                    return if (std.mem.eql(u8, name, inactive ++ suffix)) "ring" else null;
                }

                fn both(name: [:0]const u8) !?[]const u8 {
                    if (try correct(name)) |ring| return ring;
                    return wrong(name);
                }
            };
            try std.testing.expect(try backend.localKeyring(store, Env.empty) == null);
            try std.testing.expectEqualStrings("ring", (try backend.localKeyring(store, Env.correct)).?);
            try std.testing.expectError(error.InvalidConfiguration, backend.live(Env.wrong));
            try std.testing.expectError(error.InvalidConfiguration, backend.localKeyring(store, Env.both));
        }
    }
}

test "replica protection validates the live plan before session recovery" {
    const Env = struct {
        fn valid(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_WAL_KEYRING")) return "wal";
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_PRIMARY_KEYRING")) return "primary";
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_DATA_KEYRING")) return "apply";
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE")) return "01010101010101010101010101010101";
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_DATA_SNAPSHOT_KEYRING")) return "transfer";
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_CHECKPOINT_ENTRIES")) return "12";
            return null;
        }

        fn partial(name: [:0]const u8) !?[]const u8 {
            if (std.mem.endsWith(u8, name, "_SCOPE")) return null;
            return valid(name);
        }

        fn quepaxa(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_QUEPAXA_PRIMARY_KEYRING")) return "primary";
            return null;
        }

        fn missingWal(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_WAL_KEYRING")) return null;
            return valid(name);
        }

        fn wrongCheckpoint(name: [:0]const u8) !?[]const u8 {
            if (std.mem.eql(u8, name, "ANTFLY_RAFT_CHECKPOINT_ENTRIES")) return "12";
            return quepaxa(name);
        }
    };
    const raft = try Backend.raft.live(Env.valid);
    try std.testing.expect(raft.raftTransfer());
    try raft.requireRaftReturnStaging();
    const missing_wal = try Backend.raft.live(Env.missingWal);
    try std.testing.expectError(error.UnsupportedRaftReturnHost, missing_wal.requireRaftReturnStaging());
    var incomplete = raft;
    incomplete.data.?.apply_keyring = null;
    try std.testing.expectError(error.UnsupportedRaftReturnHost, incomplete.requireRaftReturnStaging());
    inline for (std.meta.tags(Backend)) |backend| {
        var plan: LivePlan = .{ .backend = backend, .primary = null, .data = null };
        try plan.requireRaftReturnStaging();
        plan.primary = "primary";
        try std.testing.expectError(error.UnsupportedRaftReturnHost, plan.requireRaftReturnStaging());
    }
    try std.testing.expectEqual(@as(u64, 12), raft.checkpoint_entries.?);
    try std.testing.expectError(error.InvalidConfiguration, Backend.raft.live(Env.partial));
    const donor = try Backend.quepaxa.live(Env.quepaxa);
    try std.testing.expectEqualStrings("primary", donor.primary.?);
    try std.testing.expect(!donor.raftPrimary());
    try std.testing.expect(!donor.raftTransfer());
    try std.testing.expectError(error.UnsupportedRaftReturnHost, donor.requireRaftReturnStaging());
    try std.testing.expectError(error.InvalidConfiguration, Backend.quepaxa.live(Env.wrongCheckpoint));
}
