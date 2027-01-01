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

//! Kernel coverage of discovery/configuration dependencies. This is opt-in:
//! kernel-invisible writers still require force_rescan. Incomplete coverage,
//! allocation loss or overflow uses ordinary discovery and source reads.
const std = @import("std");
const Watch = @import("source_watch.zig").Watch;
const Token = @import("source_watch.zig").Token;
pub const Journal = struct {
    io: std.Io,
    budget: @import("antfly_regex").Budget,
    watch: Watch,
    native: @import("path_watch.zig").Events,
    displays: std.StringHashMapUnmanaged([]const u8) = .empty,
    generation: ?*const @import("workspace_store.zig").Generation = null,
    directory_aliases: bool = false,
    allow_native_sources: bool = false,
    dependencies: std.StringHashMapUnmanaged(Dependency) = .empty,
    // Only aliases need a per-refresh stat. Their intermediate links may
    // change outside both the lexical and the resolved directory chains.
    aliases: std.StringHashMapUnmanaged(void) = .empty,
    inventories: std.StringHashMapUnmanaged(?@import("directory_stamp.zig").Stamp) = .empty,
    native_active: bool = false,
    native_refresh: bool = false,
    native_covered: bool = false,
    native_epoch: u64 = 0,
    rejection: []const u8 = "none",
    tokens: std.StringHashMapUnmanaged(Token) = .empty,
    // Borrowed paths route ancestor invalidations to dependent descendants.
    routing: std.ArrayList(Routing) = .empty,
    roots: std.ArrayList(Root) = .empty,
    membership_dirs: std.ArrayList(Membership) = .empty,
    allow_membership: bool = false,
    path_checks: usize = 0,
    directory_checks: usize = 0,
    coverage: bool = true,
    sources_covered: bool = false,
    source_epoch: u64 = 0,
    sealed: bool = false,
    const Dependency = struct { absolute: []const u8, parent_slot: usize, present: bool };
    const Routing = struct {
        // Mark the inode, so an alias used as a discovery input also wins
        // over a registration made only to watch an ancestor pathname.
        capture_input: bool = false,
        sequence: u64 = std.math.maxInt(u64),
        generation: u64 = 0,
        paths: std.ArrayList([]const u8) = .empty,
        dependencies: std.ArrayList(struct { path: []const u8, present: bool }) = .empty,
    };
    pub const Root = struct { path: []const u8, display: []const u8 };
    pub const Membership = struct { path: []const u8, display: []const u8, stamp: @import("directory_stamp.zig").Stamp, native_names: bool = false };
    pub fn init(a: std.mem.Allocator, io: std.Io) Journal {
        return initLimited(a, io, 32 * 1024 * 1024, 65536);
    }
    pub fn initLimited(a: std.mem.Allocator, io: std.Io, memory: usize, slots: usize) Journal {
        var native = @import("path_watch.zig").Events.init(a, io);
        native.budget.limit = memory / 4;
        return .{ .io = io, .budget = .{ .backing = a, .limit = memory - memory / 4 }, .watch = Watch.initNamespace(slots), .native = native };
    }
    fn ensureRouting(self: *Journal) !void {
        const count = self.watch.slots.items.len;
        if (count <= self.routing.items.len) return;
        const old = self.routing.items.len;
        try self.routing.ensureTotalCapacityPrecise(self.budget.allocator(), count);
        self.routing.items.len = count;
        @memset(self.routing.items[old..], .{});
    }
    pub fn deinit(self: *Journal) void {
        self.watch.deinit();
        self.native.deinit();
        self.clearMetadata();
    }
    fn clearMetadata(self: *Journal) void {
        for (self.roots.items) |root| {
            self.budget.allocator().free(root.path);
            self.budget.allocator().free(root.display);
        }
        self.roots.deinit(self.budget.allocator());
        self.roots = .empty;
        self.membership_dirs.deinit(self.budget.allocator());
        self.membership_dirs = .empty;
        for (self.routing.items) |*route| {
            route.paths.deinit(self.budget.allocator());
            route.dependencies.deinit(self.budget.allocator());
        }
        self.routing.deinit(self.budget.allocator());
        self.routing = .empty;
        self.freeDisplays();
        var inventories = self.inventories.keyIterator();
        while (inventories.next()) |key| self.budget.allocator().free(key.*);
        self.inventories.deinit(self.budget.allocator());
        self.inventories = .empty;
        var dependencies = self.dependencies.keyIterator();
        while (dependencies.next()) |key| self.budget.allocator().free(key.*);
        self.aliases.deinit(self.budget.allocator());
        self.aliases = .empty;
        self.dependencies.deinit(self.budget.allocator());
        self.dependencies = .empty;
        var it = self.tokens.keyIterator();
        while (it.next()) |key| self.budget.allocator().free(key.*);
        self.tokens.deinit(self.budget.allocator());
        self.tokens = .empty;
    }
    pub fn reset(self: *Journal) void {
        const native_limit = self.native.budget.limit;
        self.deinit();
        self.watch.reset();
        self.native = .init(self.budget.backing, self.io);
        self.native.budget.limit = native_limit;
        self.native_active = false;
        self.directory_aliases = false;
        self.generation = null;
        self.native_covered = false;
        self.coverage = true;
        self.sources_covered = false;
        self.sealed = false;
    }
    pub fn rediscover(self: *Journal) void {
        self.native.poll();
        if (@import("builtin").os.tag == .linux and self.native.isFailed()) {
            self.reset();
            return;
        }
        // Keep healthy OS subscriptions across file-only/configuration changes.
        // Namespace/configuration witnesses are rebuilt before discovery reads;
        // no earlier membership certificate survives this transition.
        self.watch.reset();
        self.clearMetadata();
        self.native.retire(self.native.checkpoint());
        self.native_active = false;
        self.native_refresh = false;
        self.directory_aliases = false;
        self.native_covered = false;
        self.coverage = true;
        self.sources_covered = false;
        self.sealed = false;
    }
    pub fn clean(self: *Journal) bool {
        self.watch.poll();
        const intact = self.sealed and self.coverage and !self.watch.failed and self.watch.fd >= 0 and self.watch.event_count == 0;
        self.native_refresh = self.native_active or !intact;
        if (!self.native_refresh and intact) return self.aliasesIntact();
        return self.namespaceClean();
    }
    fn failMetadata(self: *Journal) void {
        self.coverage = false;
        self.native.fail();
    }
    pub fn inventory(self: *Journal, path: []const u8, value: ?@import("directory_stamp.zig").Stamp) void {
        const a = self.budget.allocator();
        if (self.inventories.getPtr(path)) |old| {
            old.* = value;
            return;
        }
        const key = a.dupe(u8, path) catch {
            self.failMetadata();
            return;
        };
        self.inventories.put(a, key, value) catch {
            a.free(key);
            self.failMetadata();
        };
    }
    pub fn rearmDirectories(self: *Journal) void {
        if (!self.coverage) return;
        const count = self.watch.event_count;
        var event_index: usize = 0;
        // Rearming can grow Watch.events along with its slots. Reload from the
        // owner instead of retaining a slice across a possible reallocation.
        while (event_index < count) : (event_index += 1) {
            const slot = self.watch.events.items[event_index];
            for (self.routing.items[slot].paths.items) |path| {
                const prior = self.tokens.getPtr(path) orelse continue;
                if (self.watch.intact(prior.*)) continue;
                var dir = std.Io.Dir.cwd().openDir(self.io, path, .{}) catch continue;
                defer dir.close(self.io);
                const token = self.watch.armDirectory(dir) orelse continue;
                // A racing replacement can admit a new slot while rearming. Its
                // event route must exist before any subsequent poll can expose it.
                self.ensureRouting() catch {
                    self.watch.release(token);
                    self.failMetadata();
                    return;
                };
                if (token.slot >= self.routing.items.len or token.generation != prior.generation or token.generation != self.routing.items[token.slot].generation or token.sequence != self.routing.items[token.slot].sequence) {
                    self.watch.release(token);
                    continue;
                }
                self.watch.certify(token);
                self.watch.release(prior.*);
                prior.* = token;
            }
        }
        self.watch.poll();
        for (self.watch.events.items[0..self.watch.event_count]) |slot| for (self.routing.items[slot].paths.items) |path| {
            if (!self.watch.intact(self.tokens.get(path).?)) return;
        };
        self.watch.clearEvents();
    }
    pub fn registerRoot(self: *Journal, path: []const u8, display: []const u8) void {
        for (self.roots.items) |existing| if (std.mem.eql(u8, existing.path, path) and std.mem.eql(u8, existing.display, display)) return;
        const a = self.budget.allocator();
        const key = a.dupe(u8, path) catch {
            self.failMetadata();
            return;
        };
        const shown = a.dupe(u8, display) catch {
            a.free(key);
            self.failMetadata();
            return;
        };
        self.roots.append(a, .{ .path = key, .display = shown }) catch {
            a.free(key);
            a.free(shown);
            self.failMetadata();
        };
    }
    pub fn displayDirectory(self: *Journal, path: []const u8, display: []const u8) void {
        self.directory(path);
        const a = self.budget.allocator();
        const canonical = std.Io.Dir.cwd().realPathFileAlloc(self.io, path, a) catch {
            self.failMetadata();
            return;
        };
        defer a.free(canonical);
        if (self.displays.get(canonical)) |prior| {
            if (!std.mem.eql(u8, prior, display)) self.directory_aliases = true;
            return;
        }
        const key = a.dupe(u8, canonical) catch {
            self.failMetadata();
            return;
        };
        const value = a.dupe(u8, display) catch {
            a.free(key);
            self.failMetadata();
            return;
        };
        self.displays.put(a, key, value) catch {
            a.free(key);
            a.free(value);
            self.failMetadata();
        };
    }
    fn freeDisplays(self: *Journal) void {
        var it = self.displays.iterator();
        while (it.next()) |item| {
            self.budget.allocator().free(item.key_ptr.*);
            self.budget.allocator().free(item.value_ptr.*);
        }
        self.displays.deinit(self.budget.allocator());
        self.displays = .empty;
        self.generation = null;
    }
    pub fn sourceIndex(self: *Journal, path: []const u8) ?usize {
        const generation = self.generation orelse return null;
        const prefix = self.displays.get(std.fs.path.dirname(path) orelse "/") orelse return null;
        var buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
        const display = if (prefix.len == 0) std.fs.path.basename(path) else std.fmt.bufPrint(&buffer, "{s}/{s}", .{ prefix, std.fs.path.basename(path) }) catch return null;
        const entry = generation.find(display) orelse return null;
        return (@intFromPtr(entry) - @intFromPtr(generation.entries.items.ptr)) / @sizeOf(@TypeOf(entry.*));
    }
    fn rememberAlias(self: *Journal, path: []const u8) void {
        const key = self.tokens.getKey(path) orelse return self.failMetadata();
        self.aliases.put(self.budget.allocator(), key, {}) catch self.failMetadata();
    }
    fn aliasesIntact(self: *Journal) bool {
        var it = self.aliases.keyIterator();
        while (it.next()) |path| {
            const token = self.tokens.get(path.*) orelse return self.reject("lost-alias");
            self.path_checks += 1;
            if (!self.watch.identityMatchesPath(token, path.*)) return self.reject("changed-alias");
        }
        return true;
    }
    fn absolutePath(self: *Journal, path: []const u8) ![]const u8 {
        const a = self.budget.allocator();
        if (std.fs.path.isAbsolute(path)) return a.dupe(u8, path);
        // Preserve "link/.." exactly as openFile will resolve it.
        const cwd = try std.Io.Dir.cwd().realPathFileAlloc(self.io, ".", a);
        defer a.free(cwd);
        return std.fs.path.join(a, &.{ cwd, path });
    }
    fn rememberDependency(self: *Journal, path: []const u8) !Dependency {
        const a = self.budget.allocator();
        const absolute = try self.absolutePath(path);
        if (self.dependencies.get(absolute)) |prior| {
            a.free(absolute);
            return prior;
        }
        errdefer a.free(absolute);
        const present = if (std.Io.Dir.cwd().statFile(self.io, absolute, .{})) |_| true else |err| switch (err) {
            error.FileNotFound, error.NotDir => false,
            else => return err,
        };
        var parent = std.fs.path.dirname(absolute);
        var guard = absolute;
        while (parent) |name| {
            var dir = std.Io.Dir.cwd().openDir(self.io, name, .{}) catch |err| {
                if (err != error.FileNotFound and err != error.NotDir) return err;
                // Watch the first missing component. Rediscovery moves the
                // witness into that directory before a deeper file appears.
                guard = name;
                parent = std.fs.path.dirname(name);
                if (parent == null or std.mem.eql(u8, parent.?, name)) return err;
                continue;
            };
            defer dir.close(self.io);
            self.armDirectoryChain(name);
            const token = self.tokens.get(name) orelse return error.UnwatchedParent;
            if (!present) {
                // A dangling link can become readable without any event in
                // its lexical parent. Fall back until it can be resolved.
                if (!self.absent(guard)) return error.UnwatchedDependency;
                const actual = try dir.realPathFileAlloc(self.io, ".", a);
                defer a.free(actual);
                if (!std.mem.eql(u8, actual, name)) self.rememberAlias(name);
            }
            const record: Dependency = .{ .absolute = absolute, .parent_slot = token.slot, .present = present };
            try self.dependencies.ensureUnusedCapacity(a, 1);
            try self.routing.items[token.slot].dependencies.append(a, .{ .path = guard, .present = present });
            self.dependencies.putAssumeCapacity(absolute, record);
            return record;
        }
        return error.UnwatchedParent;
    }
    fn absent(self: *Journal, path: []const u8) bool {
        _ = std.Io.Dir.cwd().statFile(self.io, path, .{ .follow_symlinks = false }) catch |err|
            return err == error.FileNotFound or err == error.NotDir;
        return false;
    }
    fn reject(self: *Journal, reason: []const u8) bool {
        self.rejection = reason;
        return false;
    }
    pub fn namespaceClean(self: *Journal) bool {
        self.rejection = "none";
        if (!self.aliasesIntact()) return false;
        self.native.poll();
        self.native.lock();
        defer self.native.unlock();
        if (!self.sealed or !self.coverage or self.watch.failed or self.watch.fd < 0) return self.reject("incomplete-or-lost-coverage");
        if (@import("builtin").os.tag == .linux and (!self.native_covered or self.native.failed)) return self.reject("incomplete-directory-event-coverage");
        // Ancestor directory notifications also include unrelated siblings.
        // Revalidate every tracked pathname and absent configuration target,
        // while scanning names only in affected source directories.
        for (self.watch.events.items[0..self.watch.event_count]) |slot| {
            for (self.routing.items[slot].paths.items) |path| {
                const witness = self.tokens.get(path) orelse return self.reject("lost-path-route");
                self.path_checks += 1;
                if (!self.watch.identityMatchesPath(witness, path)) return self.reject("changed-path-identity");
                if (self.watch.intact(witness)) continue;
                var checked_dir = std.Io.Dir.cwd().openDir(self.io, path, .{}) catch return self.reject("changed-configuration");
                checked_dir.close(self.io);
                const canonical = std.Io.Dir.cwd().realPathFileAlloc(self.io, path, self.budget.allocator()) catch return self.reject("missing-ancestor-or-dependency");
                defer self.budget.allocator().free(canonical);
                const named_paths = self.native.pathsInDirectory(canonical);
                const named = @import("builtin").os.tag == .linux and self.native_covered and !self.native.failed and self.inventories.contains(canonical) and named_paths.len != 0;
                if (named) {
                    if (!self.allow_membership) {
                        // A vanished temporary name or atomic save need no
                        // enumeration. Names of eligible files must still exist
                        // as regular files; actual membership changes stage.
                        for (named_paths) |event_path| {
                            if (self.native.paths.get(event_path).?) return self.reject("directory-topology-or-metadata");
                            const known = self.sourceIndex(event_path) != null;
                            const stat = std.Io.Dir.cwd().statFile(self.io, event_path, .{ .follow_symlinks = false }) catch |err| {
                                if ((err == error.FileNotFound or err == error.NotDir) and !known) continue;
                                return self.reject("named-directory-invalidation");
                            };
                            if (!known or stat.kind != .file) return self.reject("named-directory-invalidation");
                        }
                    }
                    var recorded = false;
                    for (self.membership_dirs.items) |pending| if (std.mem.eql(u8, pending.path, canonical)) {
                        recorded = true;
                        break;
                    };
                    if (self.allow_membership and !recorded) self.membership_dirs.append(self.budget.allocator(), .{ .path = self.inventories.getKey(canonical).?, .display = self.displays.get(canonical) orelse return self.reject("unrouted-membership"), .stamp = .{}, .native_names = true }) catch return self.reject("membership-budget");
                } else if (self.inventories.get(canonical)) |optional_baseline| {
                    const baseline = optional_baseline orelse return self.reject("uncertified-directory");
                    self.directory_checks += 1;
                    const current = @import("directory_stamp.zig").Stamp.capture(self.io, canonical) catch return self.reject("unstable-directory");
                    if (!baseline.same(current)) {
                        if (!self.allow_membership or baseline.inode != current.inode or baseline.permissions != current.permissions or !std.mem.eql(u8, &baseline.topology, &current.topology)) return self.reject("directory-membership-changed");
                        const display = self.displays.get(canonical) orelse return self.reject("unrouted-membership");
                        var recorded = false;
                        for (self.membership_dirs.items) |pending| if (std.mem.eql(u8, pending.path, canonical)) {
                            if (!pending.stamp.same(current)) return self.reject("racing-membership");
                            recorded = true;
                            break;
                        };
                        if (!recorded) {
                            const stable = self.inventories.getKey(canonical).?;
                            self.membership_dirs.append(self.budget.allocator(), .{ .path = stable, .display = display, .stamp = current }) catch return self.reject("membership-budget");
                        }
                    }
                }
                const checkpoint = self.watch.observed(witness) orelse return self.reject("lost-directory-witness");
                self.routing.items[checkpoint.slot].sequence = checkpoint.sequence;
                self.routing.items[checkpoint.slot].generation = checkpoint.generation;
            }
            for (self.routing.items[slot].dependencies.items) |guard| {
                self.path_checks += 1;
                if (guard.present) {
                    _ = std.Io.Dir.cwd().statFile(self.io, guard.path, .{}) catch return self.reject("unreadable-configuration");
                } else if (!self.absent(guard.path)) return self.reject("configuration-membership-changed");
            }
        }
        var it = self.native.paths.iterator();
        while (it.next()) |event| {
            if (event.value_ptr.*) return self.reject("directory-topology-or-metadata");
            const name = std.fs.path.basename(event.key_ptr.*);
            if (self.allow_membership and (std.mem.eql(u8, name, ".gitignore") or std.mem.eql(u8, name, ".ignore") or std.mem.eql(u8, name, ".rgignore") or std.mem.eql(u8, name, ".git"))) return self.reject("configuration-membership");
            if (self.dependencies.contains(event.key_ptr.*)) return self.reject("configuration");
            if (self.allow_membership) {
                var covered = false;
                for (self.membership_dirs.items) |pending| if (std.mem.eql(u8, pending.path, std.fs.path.dirname(event.key_ptr.*) orelse "/")) {
                    covered = true;
                    break;
                };
                if (covered) continue;
            }
            if (self.sourceIndex(event.key_ptr.*) != null) {
                const stat = std.Io.Dir.cwd().statFile(self.io, event.key_ptr.*, .{}) catch return self.reject("removed-source");
                if (stat.kind != .file) return self.reject("source-kind-changed");
                continue;
            }
            // A temporary atomic-save name may have disappeared before refresh.
            // Existing unknown names can affect discovery/ignore rules.
            _ = std.Io.Dir.cwd().statFile(self.io, event.key_ptr.*, .{}) catch |err| {
                if (err == error.FileNotFound or err == error.NotDir) continue;
                return self.reject("unreadable-path");
            };
            return self.reject("new-membership");
        }
        return true;
    }
    pub fn nativeDirty(self: *Journal) bool {
        self.native.lock();
        defer self.native.unlock();
        return self.native.epoch != self.native_epoch;
    }
    fn insert(self: *Journal, path: []const u8, token: ?Token) void {
        const value = token orelse {
            self.coverage = false;
            return;
        };
        self.ensureRouting() catch {
            self.failMetadata();
            self.watch.release(value);
            return;
        };
        const a = self.budget.allocator();
        const key = a.dupe(u8, path) catch {
            self.coverage = false;
            self.watch.release(value);
            return;
        };
        self.tokens.put(a, key, value) catch {
            self.coverage = false;
            a.free(key);
            self.watch.release(value);
            return;
        };
        self.routing.items[value.slot].paths.append(a, key) catch self.failMetadata();
        var parent = std.fs.path.dirname(key);
        if (parent == null and !std.mem.eql(u8, key, ".")) parent = ".";
        while (parent) |path_name| {
            if (self.tokens.get(path_name)) |ancestor| if (ancestor.slot != value.slot) {
                self.routing.items[ancestor.slot].paths.append(a, key) catch self.failMetadata();
            };
            const next = std.fs.path.dirname(path_name);
            if (next != null and std.mem.eql(u8, next.?, path_name)) break;
            parent = next;
        }
    }
    pub fn directory(self: *Journal, path: []const u8) void {
        self.native.track(path);
        self.directoryWitness(path);
    }
    fn directoryWitness(self: *Journal, path: []const u8) void {
        self.armDirectoryChain(path);
        self.markInput(path);
    }
    fn markInput(self: *Journal, path: []const u8) void {
        if (self.tokens.get(path)) |token| self.routing.items[token.slot].capture_input = true;
    }
    fn armDirectoryChain(self: *Journal, path: []const u8) void {
        // Bind after the owning Journal reaches its stable address. Watch
        // arrays/maps and routing share this metadata allowance.
        self.watch.allocator = self.budget.allocator();
        if (!self.coverage or self.tokens.contains(path)) return;
        if (std.fs.path.dirname(path)) |parent| {
            if (!std.mem.eql(u8, parent, path) and parent.len != 0) self.armDirectoryChain(parent);
        } else if (!std.mem.eql(u8, path, ".")) self.armDirectoryChain(".");
        if (!self.coverage) return;
        var dir = std.Io.Dir.cwd().openDir(self.io, path, .{}) catch {
            self.coverage = false;
            return;
        };
        defer dir.close(self.io);
        self.insert(path, self.watch.armDirectory(dir));
    }
    pub fn dependency(self: *Journal, path: []const u8) void {
        const file = self.observeDependency(path, .probe) catch return;
        file.close(self.io);
    }
    /// Consume the same open result that supplied the witness. Reopening a
    /// pathname could load different rules through a transient symlink.
    pub fn openDependency(self: *Journal, path: []const u8) !std.Io.File {
        return self.observeDependency(path, .read);
    }
    fn observeDependency(self: *Journal, path: []const u8, mode: enum { probe, read }) !std.Io.File {
        self.watch.allocator = self.budget.allocator();
        const dep = self.rememberDependency(path) catch {
            self.failMetadata();
            return std.Io.Dir.cwd().openFile(self.io, path, .{});
        };
        if (mode == .probe or dep.present) self.routing.items[dep.parent_slot].capture_input = true;
        const file = std.Io.Dir.cwd().openFile(self.io, path, .{}) catch |err| {
            if (dep.present or (err != error.FileNotFound and err != error.NotDir)) self.coverage = false;
            return err;
        };
        if (self.tokens.get(path)) |token| {
            self.markInput(path);
            if (!self.watch.identityMatchesFile(token, file)) self.coverage = false;
            return file;
        }
        // Conflicting observations cannot establish a reusable inventory.
        if (!dep.present) {
            self.coverage = false;
            return file;
        }
        if (!std.fs.path.isAbsolute(path)) self.directoryWitness(std.fs.path.dirname(path) orelse ".");
        const canonical = std.Io.Dir.cwd().realPathFileAlloc(self.io, path, self.budget.allocator()) catch {
            self.coverage = false;
            return file;
        };
        defer self.budget.allocator().free(canonical);
        const alias = !std.mem.eql(u8, dep.absolute, canonical);
        if (alias) {
            const target = self.rememberDependency(canonical) catch {
                self.failMetadata();
                return file;
            };
            if (!target.present) self.coverage = false;
            self.routing.items[target.parent_slot].capture_input = true;
        }
        const stat = file.stat(self.io) catch {
            self.coverage = false;
            return file;
        };
        if (stat.kind == .directory) {
            self.directory(path);
        } else {
            self.insert(path, self.watch.arm(file));
            self.markInput(path);
        }
        if (alias) self.rememberAlias(path);
        return file;
    }
    pub fn sealGeneration(self: *Journal, sources: *Watch, generation: *const @import("workspace_store.zig").Generation) void {
        self.generation = generation;
        self.seal(sources, generation.entries.items);
    }
    pub fn seal(self: *Journal, sources: *Watch, entries: anytype) void {
        var it = self.tokens.valueIterator();
        while (it.next()) |token| self.watch.certify(token.*);
        self.watch.poll();
        it = self.tokens.valueIterator();
        while (it.next()) |token| if (!self.watch.intact(token.*)) {
            // A raced enumeration or config read needs a new discovery.
            // For a pathname-only ancestor, retain the event. clean() must
            // check the routed identities before rearmDirectories() can
            // acknowledge the observed sequence.
            if (!self.watch.pending(token.*) or self.routing.items[token.slot].capture_input)
                self.coverage = false;
        };
        sources.poll();
        self.sources_covered = sources.fd >= 0 and !sources.failed;
        for (entries) |entry| {
            if (entry.blob.watcher != sources or entry.blob.token == null or !sources.intact(entry.blob.token.?)) self.sources_covered = false;
        }
        if (self.sources_covered) sources.clearEvents();
        self.native_active = !self.sources_covered;
        self.native_covered = !self.native.isFailed() and !self.directory_aliases;
        // Routing stores one canonical/display prefix per directory. The
        // generation's sorted inventory supplies file lookup; no second
        // per-file pathname table or canonicalization pass is retained.
        for (entries) |entry| if (comptime @hasField(@TypeOf(entry), "explicit_file")) {
            const requires_inode = entry.explicit_file or (entry.blob.stamp.valid and entry.blob.stamp.nlink > 1);
            if (requires_inode and (entry.blob.token == null or !sources.intact(entry.blob.token.?))) self.allow_native_sources = false;
        };
        // Events observed during capture are retained, forcing another read.
        self.native.poll();
        self.native.lock();
        if (self.native.paths.count() != 0 or self.native.failed) self.native_covered = false;
        self.native_epoch = self.native.epoch;
        self.native.unlock();
        // Only synchronous inotify queues can extend source coverage. macOS
        // source reuse always requires strict inode witnesses.
        if (@import("builtin").os.tag == .linux and self.native_covered and self.allow_native_sources) self.sources_covered = true;
        self.source_epoch = sources.epoch;
        self.sealed = true;
    }
};

test "journal covers missing optional files, directory membership and lost coverage" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/optional.ignore", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    var journal = Journal.init(std.testing.allocator, io);
    defer journal.deinit();
    if (journal.watch.fd < 0) return error.SkipZigTest;
    var sources = Watch.init();
    defer sources.deinit();
    const Empty = struct { path: []const u8, blob: struct { watcher: ?*Watch, token: ?Token } };
    journal.dependency(path);
    journal.seal(&sources, @as([]const Empty, &.{}));
    if (!journal.clean()) return error.SkipZigTest;
    try tmp.dir.writeFile(io, .{ .sub_path = "optional.ignore", .data = "new-rule" });
    try std.testing.expect(!journal.clean());
    journal.reset();
    journal.dependency(path);
    journal.seal(&sources, @as([]const Empty, &.{}));
    try std.testing.expect(journal.clean());
    try tmp.dir.writeFile(io, .{ .sub_path = "optional.ignore", .data = "modified-rule" });
    try std.testing.expect(!journal.clean());
    journal.reset();
    journal.dependency(path);
    journal.seal(&sources, @as([]const Empty, &.{}));
    try std.testing.expect(journal.clean());
    journal.watch.failClosed();
    try std.testing.expect(!journal.clean());
}

test "journal reads the watched file across a transient indirect link change" {
    if (@import("builtin").os.tag != .macos and @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "aliases", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "a", .data = "a" });
    try tmp.dir.writeFile(io, .{ .sub_path = "b", .data = "b" });
    try tmp.dir.symLink(io, "../a", "aliases/current", .{});
    try tmp.dir.symLink(io, "aliases/current", "rules", .{});
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const rules = try std.fs.path.join(a, &.{ path, "rules" });
    defer a.free(rules);
    var journal = Journal.init(a, io);
    defer journal.deinit();
    if (journal.watch.fd < 0) return error.SkipZigTest;

    const first = try journal.openDependency(rules);
    defer first.close(io);
    try std.testing.expect(journal.coverage);
    try tmp.dir.deleteFile(io, "aliases/current");
    try tmp.dir.symLink(io, "../b", "aliases/current", .{});
    var buffer: [1]u8 = undefined;
    var reader = first.reader(io, &buffer);
    try std.testing.expectEqual(@as(u8, 'a'), try reader.interface.takeByte());
    // Another read in the same capture saw B. Restoring A cannot certify it.
    const second = try journal.openDependency(rules);
    defer second.close(io);
    try tmp.dir.deleteFile(io, "aliases/current");
    try tmp.dir.symLink(io, "../a", "aliases/current", .{});
    try std.testing.expect(!journal.coverage);
}

test "journal seal preserves ancestor invalidations without certifying racing discovery inputs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "src", .default_dir);
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/src", .{tmp.sub_path});
    defer a.free(path);
    const canonical = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(canonical);
    var journal = Journal.init(a, io);
    defer journal.deinit();
    var sources = Watch.init();
    defer sources.deinit();
    if (journal.watch.fd < 0 or sources.fd < 0) return error.SkipZigTest;
    const Empty = struct { path: []const u8, blob: struct { watcher: ?*Watch, token: ?Token } };
    const empty: []const Empty = &.{};
    const Stamp = @import("directory_stamp.zig").Stamp;
    journal.directory(canonical);
    if (!journal.coverage) return error.SkipZigTest;
    journal.inventory(canonical, try Stamp.capture(io, canonical));
    const ignore = try std.fs.path.join(a, &.{ std.fs.path.dirname(canonical).?, ".ignore" });
    defer a.free(ignore);
    try std.testing.expectError(error.FileNotFound, journal.openDependency(ignore));
    try tmp.dir.writeFile(io, .{ .sub_path = "sibling", .data = "outside src" });
    journal.seal(&sources, empty);
    try std.testing.expect(journal.coverage);
    try std.testing.expect(journal.watch.event_count > 0);
    try std.testing.expect(journal.clean());
    try std.testing.expect(journal.path_checks > 0);
    try std.testing.expectEqual(0, journal.directory_checks);
    journal.rearmDirectories();
    try std.testing.expect(journal.clean());

    // A new entry can appear between enumeration and the post-walk stamp.
    // A matching stamp alone must never validate that incomplete inventory.
    journal.reset();
    journal.directory(canonical);
    try tmp.dir.writeFile(io, .{ .sub_path = "src/new", .data = "absent from walk" });
    journal.inventory(canonical, try Stamp.capture(io, canonical));
    journal.seal(&sources, empty);
    try std.testing.expect(!journal.clean());

    // An absent rule must still be absent after a racing ancestor event.
    journal.reset();
    journal.directory(canonical);
    try std.testing.expectError(error.FileNotFound, journal.openDependency(ignore));
    try tmp.dir.writeFile(io, .{ .sub_path = ".ignore", .data = "src" });
    journal.seal(&sources, empty);
    try std.testing.expect(!journal.clean());
    try tmp.dir.deleteFile(io, ".ignore");

    // A caller that will do its own lookup needs an unchanged parent.
    journal.reset();
    journal.directory(canonical);
    journal.dependency(ignore);
    try tmp.dir.writeFile(io, .{ .sub_path = ".ignore", .data = "src" });
    try tmp.dir.deleteFile(io, ".ignore");
    journal.seal(&sources, empty);
    try std.testing.expect(!journal.clean());

    // Events involving the ancestor itself require the original identities.
    journal.reset();
    journal.directory(canonical);
    try tmp.dir.rename("src", tmp.dir, "old", io);
    try tmp.dir.createDir(io, "src", .default_dir);
    journal.seal(&sources, empty);
    try std.testing.expect(!journal.clean());
}

test "directory rearming cannot acknowledge a membership event after validation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    const canonical = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(canonical);
    var journal = Journal.init(a, io);
    defer journal.deinit();
    var sources = Watch.init();
    defer sources.deinit();
    if (journal.watch.fd < 0) return error.SkipZigTest;
    journal.directory(canonical);
    journal.inventory(canonical, try @import("directory_stamp.zig").Stamp.capture(io, canonical));
    const Empty = struct { path: []const u8, blob: struct { watcher: ?*Watch, token: ?Token } };
    journal.seal(&sources, @as([]const Empty, &.{}));
    if (!journal.clean()) return error.SkipZigTest;
    if (@import("builtin").os.tag == .linux and !journal.native_covered) return error.SkipZigTest;
    try tmp.dir.writeFile(io, .{ .sub_path = ".temporary", .data = "save" });
    try tmp.dir.deleteFile(io, ".temporary");
    try std.testing.expect(journal.clean());
    try tmp.dir.writeFile(io, .{ .sub_path = "new.txt", .data = "must be discovered" });
    journal.rearmDirectories();
    try std.testing.expect(!journal.clean());
    // Old sequence approvals must not apply to reused slots after reset.
    journal.reset();
    journal.directory(canonical);
    journal.inventory(canonical, try @import("directory_stamp.zig").Stamp.capture(io, canonical));
    journal.seal(&sources, @as([]const Empty, &.{}));
    try tmp.dir.writeFile(io, .{ .sub_path = "after-reset.txt", .data = "new generation" });
    journal.rearmDirectories();
    try std.testing.expect(!journal.clean());
}

test "namespace metadata and watch tables share admission and reset releases ownership" {
    const a = std.testing.allocator;
    var journal = Journal.initLimited(a, std.testing.io, 1024 * 1024, 8);
    defer journal.deinit();
    if (journal.watch.fd < 0) return error.SkipZigTest;
    journal.directory(".");
    try std.testing.expect(journal.budget.live > 0);
    try std.testing.expect(journal.budget.live <= journal.budget.limit);
    try std.testing.expect(journal.routing.items.len <= 8);
    journal.reset();
    try std.testing.expectEqual(@as(usize, 0), journal.budget.live);
    try std.testing.expectEqual(@as(usize, 256 * 1024), journal.native.budget.limit);
    journal.budget.limit = 0;
    journal.directory(".");
    try std.testing.expect(!journal.coverage);
    journal.rearmDirectories();
    try std.testing.expectEqual(@as(usize, 0), journal.budget.live);
}

test "racing directory rearm grows routing before publishing new watch slots" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var name_buffer: [32]u8 = undefined;
    for (0..512) |i| try tmp.dir.createDir(io, try std.fmt.bufPrint(&name_buffer, "d{d}", .{i}), .default_dir);
    const relative = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(relative);
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, relative, a);
    defer a.free(root);
    // Refuse in-place growth so stale event-buffer slices fail reliably.
    var moving = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    var journal = Journal.init(moving.allocator(), io);
    defer journal.deinit();
    if (journal.watch.fd < 0 or journal.watch.limit < 512) return error.SkipZigTest;
    var i: usize = 0;
    while (journal.watch.slots.items.len == 0 or journal.watch.free_head != null) : (i += 1) {
        if (i == 512) return error.TestUnexpectedResult;
        const path = try std.fmt.allocPrint(a, "{s}/d{d}", .{ root, i });
        defer a.free(path);
        journal.directory(path);
        if (!journal.coverage) return error.SkipZigTest;
    }
    const old_size = journal.routing.items.len;
    const old_events = journal.watch.events.items.ptr;
    const target = try std.fmt.allocPrint(a, "{s}/d0", .{root});
    defer a.free(target);
    const token = journal.tokens.get(target).?;
    journal.watch.clearEvents();
    // More than one queued event catches an iterator retaining the old event
    // allocation after the first replacement grows the table.
    for (0..16) |n| {
        const path = try std.fmt.allocPrint(a, "{s}/d{d}", .{ root, n });
        defer a.free(path);
        const pending = journal.tokens.get(path).?;
        journal.watch.events.appendAssumeCapacity(pending.slot);
        journal.watch.slots.items[pending.slot].event_seen = true;
    }
    journal.watch.event_count = journal.watch.events.items.len;
    try tmp.dir.rename("d0", tmp.dir, "old", io);
    try tmp.dir.createDir(io, "d0", .default_dir);
    journal.rearmDirectories();
    try std.testing.expect(journal.routing.items.len > old_size);
    try std.testing.expect(old_events != journal.watch.events.items.ptr);
    try std.testing.expectEqual(journal.watch.slots.items.len, journal.routing.items.len);
    try std.testing.expect(!journal.watch.intact(token));
}
