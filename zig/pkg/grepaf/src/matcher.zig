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
const regex = @import("antfly_regex").search;
const Options = @import("options.zig").Options;
const Allocator = std.mem.Allocator;
pub const Span = regex.Span;
pub const Match = struct { span: Span, captures: []const ?Span, names: []const regex.CaptureName, capture_text: ?[]const u8 = null };
const Literal = struct { bytes: []const u8, insensitive: bool, order: usize };
const Regular = struct { pattern: regex.Pattern, order: usize };
const Advanced = struct { pattern: @import("pcre2.zig").Pattern, order: usize };
/// Immutable compiled programs are shared; mutable VM/DFA scratch belongs to a
/// matcher. Atomic ownership makes worker and library-client lifetimes explicit.
const Program = struct {
    a: Allocator,
    references: std.atomic.Value(usize) = .init(1),
    prefilter: ?regex.prefilter.Set = null,
    absolute_start: bool = false,
    crosses_records: bool = false,
    direct: std.ArrayList(Literal) = .empty,
    regular: std.ArrayList(Regular) = .empty,
    advanced: std.ArrayList(Advanced) = .empty,
    fn release(self: *Program) void {
        if (self.references.fetchSub(1, .acq_rel) != 1) return;
        if (self.prefilter) |*set| set.deinit();
        self.clearPatterns();
        self.direct.deinit(self.a);
        self.regular.deinit(self.a);
        self.advanced.deinit(self.a);
        self.a.destroy(self);
    }
    fn clearPatterns(self: *Program) void {
        for (self.direct.items) |item| self.a.free(item.bytes);
        for (self.regular.items) |*item| item.pattern.deinit();
        for (self.advanced.items) |*item| item.pattern.deinit();
        self.direct.clearRetainingCapacity();
        self.regular.clearRetainingCapacity();
        self.advanced.clearRetainingCapacity();
    }
    fn compileAll(self: *Program, o: *const Options) !void {
        var order: usize = 0;
        for (o.patterns.items) |raw| {
            if (o.multiline) {
                try self.compile(raw, o, order);
                order += 1;
            } else {
                var split = std.mem.splitScalar(u8, raw, '\n');
                while (split.next()) |pattern| {
                    try self.compile(pattern, o, order);
                    order += 1;
                }
            }
        }
    }
    fn buildPrefilter(self: *Program, o: *const Options) !void {
        self.crosses_records = self.matchesAcrossRecords(o);
        for (self.regular.items) |item| self.absolute_start = self.absolute_start or regex.hasAbsoluteStart(item.pattern.states);
        for (self.advanced.items) |item| self.absolute_start = self.absolute_start or regex.hasAbsoluteStart(item.pattern.pattern.states);
        if (self.advanced.items.len > 0 or self.direct.items.len + self.regular.items.len < 4) return;
        var needles: std.ArrayList(regex.prefilter.Needle) = .empty;
        defer needles.deinit(self.a);
        for (self.direct.items) |item| try needles.append(self.a, .{ .bytes = item.bytes, .insensitive = item.insensitive, .unicode = o.unicode });
        for (self.regular.items) |item| {
            if (item.pattern.prefilter.len == 0) return;
            try needles.append(self.a, .{ .bytes = item.pattern.prefilter });
        }
        self.prefilter = regex.prefilter.Set.init(self.a, needles.items, @min(o.regex_size_limit, 1024 * 1024)) catch |err| switch (err) {
            error.PrefilterTooLarge, error.UnsupportedPrefilter => null,
            else => return err,
        };
    }
    fn matchesAcrossRecords(self: *const Program, o: *const Options) bool {
        if (self.advanced.items.len > 0) return true;
        const terminator: u6 = if (o.null_data) 0 else 10;
        for (self.direct.items) |item| if (std.mem.indexOfScalar(u8, item.bytes, terminator) != null) return true;
        for (self.regular.items) |item| for (item.pattern.states) |state| {
            if ((state.tag == .consume or state.tag == .repeat_consume) and state.ascii_mask[0] & (@as(u64, 1) << terminator) != 0) return true;
        };
        return false;
    }
    fn compile(self: *Program, raw: []const u8, o: *const Options, order: usize) !void {
        // Bare nonempty alternatives are an exact literal union. Keep source
        // order for ties, so a|aa still chooses a at the same starting byte.
        if (o.engine != .pcre2 and !o.fixed and !(o.multiline and o.whole_line) and std.mem.indexOfScalar(u8, raw, '|') != null and std.mem.indexOfAny(u8, raw, "\\.*+?()[]{}^$") == null) literal_union: {
            var parts = std.mem.splitScalar(u8, raw, '|');
            var count: usize = 0;
            while (parts.next()) |part| {
                count += 1;
                if (part.len == 0 or count > 64) break :literal_union;
            }
            if (raw.len + count * @sizeOf(Literal) > o.regex_size_limit) break :literal_union;
            const insensitive = o.ignore_case or (o.smart_case and !regex.hasUpperLiteral(self.a, raw, false, o.unicode));
            parts.reset();
            while (parts.next()) |part| {
                if (o.unicode and !std.unicode.utf8ValidateSlice(part)) return error.InvalidRegex;
                const bytes = try self.a.dupe(u8, part);
                errdefer self.a.free(bytes);
                try self.direct.append(self.a, .{ .bytes = bytes, .insensitive = insensitive, .order = order });
            }
            return;
        }
        const direct = o.engine != .pcre2 and (o.fixed or std.mem.indexOfAny(u8, raw, "\\.*+?()[]{}^$|") == null) and !(o.multiline and o.whole_line);
        const insensitive = o.ignore_case or (o.smart_case and !regex.hasUpperLiteral(self.a, raw, o.fixed or direct, o.unicode));
        if (direct) {
            if (o.unicode and !std.unicode.utf8ValidateSlice(raw)) return error.InvalidRegex;
            const bytes = try self.a.dupe(u8, raw);
            errdefer self.a.free(bytes);
            try self.direct.append(self.a, .{ .bytes = bytes, .insensitive = insensitive, .order = order });
            return;
        }
        const pattern = if (o.fixed) try quote(self.a, raw) else try self.a.dupe(u8, raw);
        defer self.a.free(pattern);
        if (o.engine == .pcre2) {
            var advanced = try @import("pcre2.zig").Pattern.init(self.a, pattern, o, insensitive);
            errdefer advanced.deinit();
            try self.advanced.append(self.a, .{ .pattern = advanced, .order = order });
            return;
        }
        // Ripgrep parses each expression inside a noncapturing group. This also
        // preserves its rejection of an unterminated extended-mode comment.
        const grouped = try std.fmt.allocPrint(self.a, "(?:{s})", .{pattern});
        defer self.a.free(grouped);
        var regular = regex.Pattern.init(self.a, grouped, .{ .insensitive = insensitive, .unicode = o.unicode, .multiline = true, .dotall = o.multiline_dotall, .whole_word = o.word, .whole_line = o.whole_line, .crlf = o.crlf, .line_terminator = if (o.null_data and !o.multiline) 0 else '\n' }) catch |err| {
            if (o.engine != .auto) return err;
            var advanced = try @import("pcre2.zig").Pattern.init(self.a, pattern, o, insensitive);
            errdefer advanced.deinit();
            try self.advanced.append(self.a, .{ .pattern = advanced, .order = order });
            return;
        };
        errdefer regular.deinit();
        if (regular.arena.queryCapacity() > o.regex_size_limit) {
            if (o.engine != .auto) return error.RegexTooLarge;
            var advanced = try @import("pcre2.zig").Pattern.init(self.a, pattern, o, insensitive);
            errdefer advanced.deinit();
            try self.advanced.append(self.a, .{ .pattern = advanced, .order = order });
            regular.deinit();
            return;
        }
        try self.regular.append(self.a, .{ .pattern = regular, .order = order });
    }
};
pub const Matcher = struct {
    a: Allocator,
    options: *const Options,
    program: *Program,
    failure: ?anyerror = null,
    runners: std.ArrayList(Scratch) = .empty,
    advanced: std.ArrayList(@import("pcre2.zig").Pattern) = .empty,
    literal_capture: [1]?Span = .{null},
    record_captures: std.ArrayList(?Span) = .empty,
    capture_mode: regex.Runner.CaptureMode = .full,
    const Scratch = struct { vm: regex.Runner, dfa: ?regex.Dfa = null, dfa_allowed: bool = true };
    pub fn init(a: Allocator, o: *const Options) !Matcher {
        return initMode(a, o, .full);
    }
    pub fn initForSearch(a: Allocator, o: *const Options) !Matcher {
        return initMode(a, o, if (o.replacement != null) .full else .span);
    }
    fn initMode(a: Allocator, o: *const Options, mode: regex.Runner.CaptureMode) !Matcher {
        const program = try a.create(Program);
        program.* = .{ .a = a };
        errdefer program.release();
        try program.compileAll(o);
        if (o.engine == .auto and program.advanced.items.len > 0 and program.regular.items.len + program.direct.items.len > 0) {
            // A pattern requiring PCRE selects its dialect for the entire set,
            // including literals compiled before encountering that pattern.
            program.clearPatterns();
            var selected = o.*;
            selected.engine = .pcre2;
            try program.compileAll(&selected);
        }
        try program.buildPrefilter(o);
        return initScratch(a, o, program, mode);
    }
    pub fn clone(self: *const Matcher, a: Allocator) !Matcher {
        _ = self.program.references.fetchAdd(1, .monotonic);
        errdefer self.program.release();
        return initScratch(a, self.options, self.program, self.capture_mode);
    }
    fn initScratch(a: Allocator, o: *const Options, program: *Program, mode: regex.Runner.CaptureMode) !Matcher {
        var self = Matcher{ .a = a, .options = o, .program = program, .capture_mode = mode };
        errdefer self.freeScratch();
        for (program.regular.items) |*item| {
            var vm = try regex.Runner.initMode(a, &item.pattern, mode);
            errdefer vm.deinit();
            try self.runners.append(a, .{ .vm = vm });
        }
        for (program.advanced.items) |*item| {
            var runner = try item.pattern.clone(a);
            errdefer runner.deinit();
            try self.advanced.append(a, runner);
        }
        return self;
    }
    fn freeScratch(self: *Matcher) void {
        self.record_captures.deinit(self.a);
        for (self.runners.items) |*runner| {
            runner.vm.deinit();
            if (runner.dfa) |*dfa| dfa.deinit();
        }
        self.runners.deinit(self.a);
        for (self.advanced.items) |*runner| runner.deinit();
        self.advanced.deinit(self.a);
    }
    pub fn deinit(self: *Matcher) void {
        self.freeScratch();
        self.program.release();
    }
    pub fn find(self: *Matcher, text: []const u8, offset: usize) ?Match {
        var best: ?Match = null;
        var best_order: usize = std.math.maxInt(usize);
        for (self.program.direct.items) |item| if (regex.literal.find(text, item.bytes, offset, item.insensitive, self.options.unicode, self.options.word, self.options.whole_line)) |span| {
            if (best == null or span.start < best.?.span.start or (span.start == best.?.span.start and item.order < best_order)) {
                self.literal_capture[0] = .{ .start = span.start, .end = span.end };
                best = .{ .span = self.literal_capture[0].?, .captures = &self.literal_capture, .names = &.{} };
                best_order = item.order;
            }
        };
        for (self.runners.items, self.program.regular.items) |*runner, *item| {
            const found = runner.vm.find(text, offset);
            if (runner.vm.failure) |err| {
                self.failure = err;
                return null;
            }
            if (found) |match| if (best == null or match.span.start < best.?.span.start or (match.span.start == best.?.span.start and item.order < best_order)) {
                best = .{ .span = match.span, .captures = match.captures, .names = item.pattern.names };
                best_order = item.order;
            };
        }
        for (self.advanced.items, self.program.advanced.items) |*runner, item| {
            const found = runner.find(text, offset) catch |err| {
                self.failure = err;
                return null;
            };
            if (found) |match| if (best == null or match.span.start < best.?.span.start or (match.span.start == best.?.span.start and item.order < best_order)) {
                best = .{ .span = match.span, .captures = match.captures, .names = item.pattern.names };
                best_order = item.order;
            };
        }
        return best;
    }
    /// One immutable input scan owns its record cursor. Caching the current
    /// window here avoids rescanning a long record for every dense match, and
    /// cannot mistake a reused input buffer for an unchanged subject.
    pub const Subject = struct {
        matcher: *Matcher,
        text: []const u8,
        record_scoped: bool,
        start: usize = 0,
        end: usize = 0,
        terminated: bool = false,
        selected: bool = false,
        initialized: bool = false,

        pub fn find(self: *Subject, offset: usize) ?Match {
            if (!self.record_scoped) return self.matcher.find(self.text, offset);
            if (offset > self.text.len) return null;
            var cursor = offset;
            if (!self.initialized or cursor < self.start or cursor >= self.end) {
                self.start = if (cursor == self.end and self.initialized) cursor else if (std.mem.lastIndexOfScalar(u8, self.text[0..cursor], 0)) |last| last + 1 else 0;
                self.initialized = false;
            }
            while (self.start < self.text.len) {
                if (!self.initialized) {
                    const term = std.mem.indexOfScalarPos(u8, self.text, self.start, 0);
                    self.terminated = term != null;
                    self.end = if (term) |at| at + 1 else self.text.len;
                    // Match selection retains the raw delimiter. Once selected,
                    // captures/counts enumerate the record without that byte,
                    // matching the regular engine's record-oriented execution.
                    const candidate = self.matcher.find(self.text[self.start..self.end], 0);
                    self.selected = if (candidate) |hit| !self.terminated or hit.span.start < self.end - self.start else false;
                    self.initialized = true;
                }
                const subject_end = self.end - @intFromBool(self.terminated);
                if (self.selected and cursor <= subject_end) {
                    if (self.matcher.find(self.text[self.start..subject_end], cursor - self.start)) |found| {
                        self.matcher.record_captures.resize(self.matcher.a, found.captures.len) catch |err| {
                            self.matcher.failure = err;
                            return null;
                        };
                        for (found.captures, self.matcher.record_captures.items) |capture, *target| {
                            target.* = if (capture) |span| .{ .start = self.start + span.start, .end = self.start + span.end } else null;
                        }
                        return .{
                            .span = .{ .start = self.start + found.span.start, .end = self.start + found.span.end },
                            .captures = self.matcher.record_captures.items,
                            .names = found.names,
                        };
                    }
                }
                if (self.matcher.failure != null or self.end == self.text.len) return null;
                self.start = self.end;
                cursor = self.start;
                self.initialized = false;
            }
            return null;
        }
    };
    pub fn subject(self: *Matcher, text: []const u8) Subject {
        return .{ .matcher = self, .text = text, .record_scoped = self.options.multiline and self.options.null_data and !self.multilineUsesMatches() };
    }
    /// Mandatory literals prove absence; they never approximate relevance.
    pub fn canReject(self: *const Matcher, text: []const u8) bool {
        if (self.program.prefilter) |*set| return !set.mayMatch(text);
        if (self.program.advanced.items.len > 0 or self.program.direct.items.len + self.program.regular.items.len == 0) return false;
        for (self.program.direct.items) |item| {
            if (item.insensitive) {
                if (!regex.literal.isAscii(item.bytes) or !regex.literal.isAscii(text) or regex.literal.findAsciiFolded(text, item.bytes, 0) != null) return false;
            } else if (regex.literal.findExact(text, item.bytes, 0) != null) return false;
        }
        for (self.program.regular.items) |item| if (item.pattern.prefilter.len == 0 or regex.literal.findExact(text, item.pattern.prefilter, 0) != null) return false;
        return true;
    }
    /// A successful proof also excludes NUL, so binary classification and
    /// literal rejection can share one pass over an input window.
    pub fn rejectLiteralAndBinary(self: *const Matcher, text: []const u8) bool {
        if (self.program.advanced.items.len != 0) return false;
        const bytes = if (self.program.direct.items.len == 1 and self.program.regular.items.len == 0) blk: {
            const item = self.program.direct.items[0];
            if (item.insensitive) return false;
            break :blk item.bytes;
        } else if (self.program.direct.items.len == 0 and self.program.regular.items.len == 1)
            self.program.regular.items[0].pattern.prefilter
        else
            return false;
        return bytes.len > 0 and !regex.literal.mayContainOrByte(text, bytes, 0);
    }
    /// Every alternative must supply a mandatory raw byte substring. An OR of
    /// their candidate filters is conservative; one unprovable branch disables
    /// pushdown. Bound query size independently of the user's pattern count.
    pub fn requiredLiterals(self: *const Matcher, a: Allocator) !?[]const []const u8 {
        const n = self.program.direct.items.len + self.program.regular.items.len;
        if (n == 0 or n > 64 or self.program.advanced.items.len != 0) return null;
        for (self.program.direct.items) |item| if (item.insensitive or item.bytes.len < 3) return null;
        for (self.program.regular.items) |item| if (item.pattern.prefilter.len < 3) return null;
        const result = try a.alloc([]const u8, n);
        errdefer a.free(result);
        var i: usize = 0;
        for (self.program.direct.items) |item| {
            for (result[0..i]) |prior| {
                if (std.mem.eql(u8, prior, item.bytes)) break;
            } else {
                result[i] = item.bytes;
                i += 1;
            }
        }
        for (self.program.regular.items) |item| {
            for (result[0..i]) |prior| {
                if (std.mem.eql(u8, prior, item.pattern.prefilter)) break;
            } else {
                result[i] = item.pattern.prefilter;
                i += 1;
            }
        }
        return try a.realloc(result, i);
    }
    /// One cheap lexical lead for an existence query. This may cover only one
    /// alternative; the caller must verify positives and scan after a miss.
    pub fn lexicalHint(self: *const Matcher) ?[]const u8 {
        const literal = if (self.program.direct.items.len > 0)
            self.program.direct.items[0].bytes
        else if (self.program.regular.items.len > 0)
            self.program.regular.items[0].pattern.prefilter
        else
            return null;
        if (literal.len > 4096) return null;
        var longest: []const u8 = "";
        var start: usize = 0;
        while (start < literal.len) {
            var end = start;
            while (end < literal.len and std.ascii.isAlphanumeric(literal[end])) end += 1;
            const word = literal[start..end];
            if (word.len <= 128 and word.len > longest.len) longest = word;
            start = end + 1;
        }
        return if (longest.len >= 3) longest else null;
    }
    pub fn singleByteLiteral(self: *const Matcher) ?u8 {
        if (!self.isLiteralSearch() or self.program.direct.items.len != 1 or self.options.word or self.options.whole_line) return null;
        const bytes = self.program.direct.items[0].bytes;
        return if (bytes.len == 1 and bytes[0] < 128) bytes[0] else null;
    }
    pub fn isLiteralSearch(self: *const Matcher) bool {
        if (self.program.direct.items.len == 0 or self.program.regular.items.len != 0 or self.program.advanced.items.len != 0) return false;
        for (self.program.direct.items) |item| if (item.insensitive) return false;
        return true;
    }
    /// Whole records before the first possible literal match can be skipped
    /// together. Keeping the candidate's record preserves word/line checks and
    /// the normal rendering, counting and budget paths.
    pub fn rejectPrefix(self: *const Matcher, text: []const u8, delimiter: u8) usize {
        if (self.program.regular.items.len > 0 or self.program.advanced.items.len > 0 or self.program.direct.items.len == 0 or self.program.prefilter != null) return if (self.canReject(text)) text.len else 0;
        var earliest = text.len;
        for (self.program.direct.items) |item| {
            if (regex.literal.find(text, item.bytes, 0, item.insensitive, self.options.unicode, false, false)) |span| earliest = @min(earliest, span.start);
            if (earliest == 0) return 0;
        }
        return if (std.mem.lastIndexOfScalar(u8, text[0..earliest], delimiter)) |last| last + 1 else 0;
    }
    pub fn jitStats(self: *const Matcher) struct { programs: usize, bytes: usize } {
        var programs: usize = 0;
        var bytes: usize = 0;
        for (self.program.advanced.items) |item| if (item.pattern.pattern.jit) |program| {
            programs += 1;
            bytes += program.memory.len;
        };
        return .{ .programs = programs, .bytes = bytes };
    }
    pub fn hasAbsoluteStart(self: *const Matcher) bool {
        return self.program.absolute_start;
    }
    pub fn allowAbsoluteStart(self: *Matcher, allowed: bool) void {
        for (self.runners.items) |*runner| runner.vm.absolute_start_allowed = allowed;
        for (self.advanced.items) |*runner| runner.runner.absolute_start_allowed = allowed;
    }
    /// Conservative sum covers nested assertions and subprograms. Admission is
    /// explicit; an accepted pattern never silently loses rendering context.
    pub fn renderContextBytes(self: *const Matcher) !usize {
        // NUL records are independent regex subjects. Previous-record bytes
        // must not change anchors or lookbehind during capture rendering.
        if (self.options.null_data) return 0;
        var bytes: usize = 0;
        for (self.program.advanced.items) |item| if (regex.hasLineAnchors(item.pattern.pattern.states)) {
            bytes = 1;
            break;
        };
        for (self.program.advanced.items) |item| for (item.pattern.pattern.states) |state| {
            if (state.tag == .look_shift) {
                bytes += @as(usize, state.second) * 4;
                if (bytes > 1024 * 1024) return error.RegexContextTooLarge;
            }
        };
        return bytes;
    }
    pub fn multilineUsesMatches(self: *const Matcher) bool {
        return self.program.crosses_records;
    }
    pub fn matches(self: *Matcher, text: []const u8) !bool {
        if (self.program.direct.items.len + self.program.regular.items.len + self.program.advanced.items.len == 0) return true;
        for (self.program.direct.items) |item| if (regex.literal.find(text, item.bytes, 0, item.insensitive, self.options.unicode, self.options.word, self.options.whole_line) != null) return true;
        const budget = self.options.dfa_size_limit / @max(1, self.options.jobs) / @max(1, self.program.regular.items.len);
        for (self.runners.items, self.program.regular.items) |*runner, *item| {
            if (item.pattern.prefilter.len > 0 and regex.literal.findExact(text, item.pattern.prefilter, 0) == null) continue;
            if (runner.dfa_allowed and runner.dfa == null) {
                runner.dfa = regex.Dfa.init(self.a, &item.pattern, budget) catch |err| switch (err) {
                    error.DfaCacheFull, error.UnsupportedDfa => blk: {
                        runner.dfa_allowed = false;
                        break :blk null;
                    },
                    else => return err,
                };
            }
            if (runner.dfa) |*dfa| {
                if (dfa.matches(text) catch |err| switch (err) {
                    error.DfaCacheFull => blk: {
                        dfa.deinit();
                        runner.dfa = null;
                        runner.dfa_allowed = false;
                        break :blk runner.vm.find(text, 0) != null;
                    },
                    else => return err,
                }) return true;
            } else if (runner.vm.find(text, 0) != null) return true;
            if (runner.vm.failure) |err| return err;
        }
        for (self.advanced.items) |*runner| if (try runner.find(text, 0) != null) return true;
        return false;
    }
    /// Counts retain only the current VM result, even on very dense lines.
    pub const Count = struct { total: usize, terminal_empty: bool = false };
    pub fn count(self: *Matcher, text: []const u8, limit: usize, terminated: bool) !Count {
        if (limit == 0) return .{ .total = 0 };
        if (limit == std.math.maxInt(usize) and !self.options.word and !self.options.whole_line and self.program.direct.items.len == 1 and self.program.regular.items.len == 0 and self.program.advanced.items.len == 0) {
            const item = self.program.direct.items[0];
            if (item.bytes.len == 1) return .{ .total = regex.literal.countByte(text, item.bytes[0], item.insensitive, self.options.unicode) };
        }
        var result: usize = 0;
        var terminal_empty = false;
        var cursor: usize = 0;
        var previous_end: ?usize = null;
        while (self.find(text, cursor)) |hit| {
            // An unterminated record's EOF can establish selection, but is
            // not an additional occurrence after an earlier visible match.
            if (!terminated and hit.span.start == text.len and hit.span.end == text.len) {
                if (result == 0) {
                    result = 1;
                    terminal_empty = true;
                }
                break;
            }
            if (!(hit.span.start == hit.span.end and previous_end != null and previous_end.? == hit.span.end)) {
                result += 1;
                terminal_empty = !terminated and hit.span.start == text.len and hit.span.end == text.len;
                previous_end = hit.span.end;
                if (result == limit) break;
            }
            cursor = if (hit.span.start == hit.span.end) self.advance(text, hit.span.end) else hit.span.end;
            if (cursor > text.len or (!terminated and cursor == text.len)) break;
        }
        if (self.failure) |err| return err;
        return .{ .total = result, .terminal_empty = terminal_empty };
    }
    /// Grep's empty-match iteration is byte based on every platform. Regex
    /// Unicode decoding remains a separate engine concern; output iteration
    /// must not change with the host OS or skip replacement positions.
    pub fn advance(_: *Matcher, text: []const u8, pos: usize) usize {
        return if (pos >= text.len) text.len + 1 else pos + 1;
    }
    pub fn replacement(a: Allocator, template: []const u8, text: []const u8, m: Match) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(a);
        var i: usize = 0;
        while (i < template.len) {
            if (template[i] != '$') {
                try out.append(a, template[i]);
                i += 1;
                continue;
            }
            i += 1;
            if (i == template.len) {
                try out.append(a, '$');
                break;
            }
            if (template[i] == '$') {
                try out.append(a, '$');
                i += 1;
                continue;
            }
            const braced = template[i] == '{';
            if (braced) i += 1;
            const start = i;
            while (i < template.len and (std.ascii.isAlphanumeric(template[i]) or template[i] == '_')) i += 1;
            if (start == i or (braced and (i == template.len or template[i] != '}'))) {
                try out.append(a, '$');
                continue;
            }
            const key = template[start..i];
            if (braced) i += 1;
            var group: ?usize = std.fmt.parseInt(usize, key, 10) catch null;
            if (group == null) for (m.names) |name| if (std.mem.eql(u8, key, name.name)) {
                // PCRE2 capture-name lookup exposes the final duplicate slot.
                group = name.index;
            };
            if (group) |g| if (g < m.captures.len) {
                if (m.captures[g]) |span| try out.appendSlice(a, (m.capture_text orelse text)[span.start..span.end]);
            };
        }
        return out.toOwnedSlice(a);
    }
};
fn quote(a: Allocator, raw: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    for (raw) |c| {
        if (std.mem.indexOfScalar(u8, "\\.*+?()[]{}^$|", c) != null) try out.append(a, '\\');
        try out.append(a, c);
    }
    return out.toOwnedSlice(a);
}
test "automatic engine selection recompiles literals and regular patterns together" {
    const a = std.testing.allocator;
    var o = Options{ .engine = .auto };
    defer o.deinit(a);
    try o.patterns.appendSlice(a, &.{ "literal", "a[0-9]+", "(?=b)" });
    var m = try Matcher.init(a, &o);
    defer m.deinit();
    try std.testing.expectEqual(0, m.program.direct.items.len);
    try std.testing.expectEqual(0, m.program.regular.items.len);
    try std.testing.expectEqual(3, m.program.advanced.items.len);
}

test "Unicode captures and replacement use source byte ranges" {
    const a = std.testing.allocator;
    var o = Options{ .ignore_case = true };
    defer o.deinit(a);
    try o.patterns.append(a, "(?P<word>\\p{L}+)=(\\d+)");
    var m = try Matcher.init(a, &o);
    defer m.deinit();
    const source = "!Été=42!";
    const found = m.find(source, 0).?;
    try std.testing.expectEqualStrings("Été=42", source[found.span.start..found.span.end]);
    const value = try Matcher.replacement(a, "${word}:$2:$$", source, found);
    defer a.free(value);
    try std.testing.expectEqualStrings("Été:42:$", value);
}

test "worker clones retain compiled programs after their original matcher is freed" {
    const a = std.testing.allocator;
    var o = Options{};
    defer o.deinit(a);
    try o.patterns.append(a, "literal");
    try o.patterns.append(a, "a[0-9]+b");
    var original = try Matcher.init(a, &o);
    var worker = try original.clone(a);
    original.deinit();
    defer worker.deinit();
    try std.testing.expect(try worker.matches("literal"));
    try std.testing.expect(try worker.matches("a123b"));
    try std.testing.expect(!try worker.matches("a123c"));
    try std.testing.expectEqualStrings("a123b", "a123b"[worker.find("a123b", 0).?.span.start..worker.find("a123b", 0).?.span.end]);
}

test "record subject cursors preserve source coordinates and isolate reused buffers" {
    const a = std.testing.allocator;
    var o = Options{ .multiline = true, .null_data = true };
    defer o.deinit(a);
    try o.patterns.append(a, "^([ab])");
    var m = try Matcher.init(a, &o);
    defer m.deinit();
    var bytes = [_]u8{ 'a', 0, 'b', 0 };
    var subject = m.subject(&bytes);
    const first = subject.find(0).?;
    try std.testing.expectEqual(Span{ .start = 0, .end = 1 }, first.span);
    try std.testing.expectEqual(first.span, first.captures[1].?);
    const second = subject.find(1).?;
    try std.testing.expectEqual(Span{ .start = 2, .end = 3 }, second.span);
    try std.testing.expectEqual(second.span, second.captures[1].?);
    try std.testing.expect(subject.find(3) == null);
    bytes[0] = 'c';
    bytes[1] = 'c';
    var reused = m.subject(&bytes);
    try std.testing.expect(reused.find(0) == null);
}
