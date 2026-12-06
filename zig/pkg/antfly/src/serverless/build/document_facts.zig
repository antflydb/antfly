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

//! Source-fenced document point index and exact scheduling summaries. Body
//! blobs have independent immutable identities: rewriting a flat document
//! segment cannot invalidate every routing entry in this copy-on-write tree.
const std = @import("std");
const Allocator = std.mem.Allocator;
const tree = @import("../graph_segment/page_tree.zig");
const page_store = @import("../graph_segment/page_store.zig");
const artifacts = @import("../artifacts/store.zig");
const refs = @import("antfly_local_sources").serverless_manifest_artifact_ref;

pub const max_document_id_bytes = 256 * 1024;
pub const max_pending_key_bytes = max_document_id_bytes + 8;

pub fn pendingOrderKeyAlloc(alloc: Allocator, lsn: u64, id: []const u8) ![]u8 {
    if (id.len == 0 or id.len > max_document_id_bytes) return error.InvalidDocumentFact;
    const key = try alloc.alloc(u8, 8 + id.len);
    std.mem.writeInt(u64, key[0..8], lsn, .big);
    @memcpy(key[8..], id);
    return key;
}

pub const BodyPack = struct {
    digest: [32]u8,
    bytes: u32,
    offset: u32,
    /// Nonzero only for a canonical body in a verified, standalone facts leaf.
    leaf_records: u64 = 0,
    leaf_digest: ?[32]u8 = null,
    leaf_bytes: u32 = 0,
    leaf_offset: u32 = 0,
    pub fn jsonStringify(self: BodyPack, writer: anytype) !void {
        if (self.leaf_digest != null) return writer.write(.{ .digest = self.digest, .bytes = self.bytes, .offset = self.offset, .leaf_records = self.leaf_records, .leaf_digest = self.leaf_digest, .leaf_bytes = self.leaf_bytes, .leaf_offset = self.leaf_offset });
        if (self.leaf_records != 0) return writer.write(.{ .digest = self.digest, .bytes = self.bytes, .offset = self.offset, .leaf_records = self.leaf_records });
        return writer.write(.{ .digest = self.digest, .bytes = self.bytes, .offset = self.offset });
    }
};
pub const max_body_pack_bytes = 64 * 1024;
pub const BodyRef = struct {
    digest: [32]u8,
    attempt: [16]u8,
    bytes: u64,
    pack: ?BodyPack = null,

    pub fn identity(self: BodyRef, domain: [32]u8) ![175]u8 {
        return (artifacts.UploadScope{ .domain = domain, .attempt = self.attempt }).artifactId(&std.fmt.bytesToHex(if (self.pack) |pack| pack.digest else self.digest, .lower));
    }
};

pub const max_inline_body_bytes = 1536;
const inline_magic = "AFDINL01";
const canonical_magic = "AFDINL02";
const leaf_reference_magic = "AFDBREF1";
const packed_leaf_reference_magic = "AFDBREF2";
const canonical_reference_magic = "AFDCREF1";

pub const Fact = struct {
    /// Borrowed only by an encoder; decoders never return page-owned slices.
    inline_payload: ?[]const u8 = null,
    canonical_body: bool = false,
    body: BodyRef,
    body_has_dependencies: bool = false,
    media_audit: ?BodyRef = null,
    source_input_bytes: ?u64 = null,
    last_lsn: u64,
    last_timestamp_ns: u64,
    /// chunk_preview, chunk_embeddings, rerank_terms.
    present: u3 = 0,
    /// lexical_sparse, chunk_preview, chunk_embeddings, rerank_terms.
    pending: u4 = 0,
    /// Named enrichment outputs (#1791) still need generating. Stored as
    /// bit 4 of the pending byte; only roots with the named extension index
    /// it (`Root.named_format`).
    named_pending: bool = false,

    pub const encoded_bytes = 144;
    pub fn encode(self: Fact) [encoded_bytes]u8 {
        std.debug.assert(self.body.pack == null);
        std.debug.assert(self.media_audit == null or self.media_audit.?.pack == null);
        var bytes = @as([encoded_bytes]u8, @splat(0));
        @memcpy(bytes[0..32], &self.body.digest);
        @memcpy(bytes[32..48], &self.body.attempt);
        std.mem.writeInt(u64, bytes[48..56], self.body.bytes, .little);
        std.mem.writeInt(u64, bytes[56..64], self.last_lsn, .little);
        std.mem.writeInt(u64, bytes[64..72], self.last_timestamp_ns, .little);
        bytes[72] = self.present;
        bytes[73] = @as(u8, self.pending) | (@as(u8, @intFromBool(self.named_pending)) << 4);
        bytes[74] = @intFromBool(self.body_has_dependencies);
        if (self.media_audit) |audit| {
            bytes[75] = 1;
            @memcpy(bytes[80..112], &audit.digest);
            @memcpy(bytes[112..128], &audit.attempt);
            std.mem.writeInt(u64, bytes[128..136], audit.bytes, .little);
        }
        if (self.source_input_bytes) |count| {
            bytes[76] = 1;
            std.mem.writeInt(u64, bytes[136..144], count, .little);
        }
        return bytes;
    }
    pub fn encodeAlloc(self: Fact, alloc: Allocator) ![]u8 {
        var unpacked = self;
        unpacked.body.pack = null;
        const length: usize = if (self.body.pack != null) 184 else if (self.source_input_bytes != null) 144 else if (self.media_audit != null) 136 else 80;
        const out = try alloc.alloc(u8, length);
        errdefer alloc.free(out);
        @memset(out, 0);
        const fixed = unpacked.encode();
        @memcpy(out[0..@min(length, 144)], fixed[0..@min(length, 144)]);
        if (self.body.pack) |pack| {
            out[77] = 1;
            @memcpy(out[144..176], &pack.digest);
            std.mem.writeInt(u32, out[176..180], pack.bytes, .little);
            std.mem.writeInt(u32, out[180..184], pack.offset, .little);
        }
        _ = try Fact.decodeBase(out, if (self.body.pack) |pack| pack.leaf_records != 0 else false);
        if (self.body.pack) |pack| if (pack.leaf_records != 0) {
            if (self.inline_payload != null or self.canonical_body) return error.InvalidDocumentFact;
            const locator = try alloc.alloc(u8, if (pack.leaf_digest != null) 256 else 208);
            errdefer alloc.free(locator);
            @memset(locator, 0);
            @memcpy(locator[0..8], if (pack.leaf_digest != null) packed_leaf_reference_magic else leaf_reference_magic);
            @memcpy(locator[16..200], out);
            std.mem.writeInt(u64, locator[200..208], pack.leaf_records, .little);
            if (pack.leaf_digest) |digest| {
                @memcpy(locator[208..240], &digest);
                std.mem.writeInt(u32, locator[240..244], pack.leaf_bytes, .little);
                std.mem.writeInt(u32, locator[244..248], pack.leaf_offset, .little);
            }
            _ = try leafBodyRef(self.body);
            alloc.free(out);
            return locator;
        };
        if (self.canonical_body and self.inline_payload == null) return error.InvalidDocumentFact;
        if (self.inline_payload) |payload| {
            if (payload.len > max_inline_body_bytes or self.body.bytes != payload.len + body_header_bytes or !std.mem.eql(u8, &bodyDigest(payload), &self.body.digest)) return error.InvalidDocumentFact;
            const envelope: usize = if (self.canonical_body) body_header_bytes else 0;
            const wrapped = try alloc.alloc(u8, @max(185, 16 + out.len + envelope + payload.len));
            @memset(wrapped, 0);
            @memcpy(wrapped[0..8], if (self.canonical_body) canonical_magic else inline_magic);
            std.mem.writeInt(u32, wrapped[8..12], @intCast(out.len), .little);
            std.mem.writeInt(u32, wrapped[12..16], @intCast(payload.len), .little);
            @memcpy(wrapped[16..][0..out.len], out);
            if (self.canonical_body) {
                @memcpy(wrapped[16 + out.len ..][0..8], "AFDBODY1");
                std.mem.writeInt(u64, wrapped[24 + out.len ..][0..8], payload.len, .little);
            }
            @memcpy(wrapped[16 + out.len + envelope ..][0..payload.len], payload);
            alloc.free(out);
            return wrapped;
        }
        return out;
    }
    pub fn decode(bytes: []const u8) !Fact {
        if ((bytes.len == 96 or bytes.len == 152 or bytes.len == 160 or bytes.len == 200) and std.mem.eql(u8, bytes[0..8], canonical_reference_magic)) {
            if (!std.mem.allEqual(u8, bytes[8..16], 0)) return error.InvalidDocumentFact;
            var fact = try Fact.decodeBase(bytes[16..], false);
            if (fact.body.pack != null) return error.InvalidDocumentFact;
            fact.canonical_body = true;
            return fact;
        }
        if ((bytes.len == 208 and std.mem.eql(u8, bytes[0..8], leaf_reference_magic)) or (bytes.len == 256 and std.mem.eql(u8, bytes[0..8], packed_leaf_reference_magic))) {
            if (!std.mem.allEqual(u8, bytes[8..16], 0)) return error.InvalidDocumentFact;
            var fact = try Fact.decodeBase(bytes[16..200], true);
            if (fact.body.pack == null) return error.InvalidDocumentFact;
            fact.body.pack.?.leaf_records = std.mem.readInt(u64, bytes[200..208], .little);
            if (bytes.len == 256) {
                if (!std.mem.allEqual(u8, bytes[248..256], 0)) return error.InvalidDocumentFact;
                fact.body.pack.?.leaf_digest = bytes[208..240].*;
                fact.body.pack.?.leaf_bytes = std.mem.readInt(u32, bytes[240..244], .little);
                fact.body.pack.?.leaf_offset = std.mem.readInt(u32, bytes[244..248], .little);
            }
            if (fact.body.pack.?.leaf_records == 0 or fact.body.pack.?.bytes > tree.max_page_bytes) return error.InvalidDocumentFact;
            _ = try leafBodyRef(fact.body);
            return fact;
        }

        if (bytes.len > 184 and (std.mem.eql(u8, bytes[0..8], inline_magic) or std.mem.eql(u8, bytes[0..8], canonical_magic)) and inlineBody(bytes) == null) return error.InvalidDocumentFact;
        if (inlineBody(bytes)) |payload| {
            const base_len = std.mem.readInt(u32, bytes[8..12], .little);
            var fact = try Fact.decode(bytes[16..][0..base_len]);
            fact.canonical_body = std.mem.eql(u8, bytes[0..8], canonical_magic);
            if (fact.body.bytes != payload.len + body_header_bytes or !std.mem.eql(u8, &bodyDigest(payload), &fact.body.digest)) return error.InvalidDocumentFact;
            return fact;
        }

        return decodeBase(bytes, false);
    }
    fn decodeBase(bytes: []const u8, leaf: bool) !Fact {
        const legacy_pack = bytes.len == 120;
        if (bytes.len != 80 and bytes.len != 120 and bytes.len != 136 and bytes.len != 144 and bytes.len != 184) return error.InvalidDocumentFact;
        if (bytes[72] > 7 or bytes[73] > 31) return error.InvalidDocumentFact;
        const has_pack = legacy_pack or bytes.len == 184;
        if (legacy_pack) {
            if (bytes[74] != 1 or !std.mem.allEqual(u8, bytes[75..80], 0)) return error.InvalidDocumentFact;
        } else {
            if (bytes[74] > 1 or bytes[75] > 1 or bytes[76] > 1 or bytes[77] != @as(u8, if (has_pack) 1 else 0) or !std.mem.allEqual(u8, bytes[78..80], 0)) return error.InvalidDocumentFact;
            if (bytes[75] == 1 and bytes.len < 136) return error.InvalidDocumentFact;
            if (bytes.len >= 136 and bytes[75] == 0 and !std.mem.allEqual(u8, bytes[80..136], 0)) return error.InvalidDocumentFact;
            if (bytes[76] == 1 and bytes.len < 144) return error.InvalidDocumentFact;
            if (bytes.len >= 144 and bytes[76] == 0 and !std.mem.allEqual(u8, bytes[136..144], 0)) return error.InvalidDocumentFact;
        }
        const body_len = std.mem.readInt(u64, bytes[48..56], .little);
        const offset: usize = if (legacy_pack) 80 else 144;
        const pack: ?BodyPack = if (has_pack) .{ .digest = bytes[offset..][0..32].*, .bytes = std.mem.readInt(u32, bytes[offset + 32 ..][0..4], .little), .offset = std.mem.readInt(u32, bytes[offset + 36 ..][0..4], .little) } else null;
        if (pack) |value| if (value.bytes > (if (leaf) @as(u32, tree.max_page_bytes) else @as(u32, max_body_pack_bytes)) or value.offset < 16 or value.offset > value.bytes or body_len < body_header_bytes or body_len > value.bytes - value.offset) return error.InvalidDocumentFact;
        return .{
            .source_input_bytes = if (!legacy_pack and bytes[76] == 1) std.mem.readInt(u64, bytes[136..144], .little) else null,
            .body = .{ .digest = bytes[0..32].*, .attempt = bytes[32..48].*, .bytes = body_len, .pack = pack },
            .body_has_dependencies = !legacy_pack and bytes[74] == 1,
            .media_audit = if (!legacy_pack and bytes[75] == 1) .{ .digest = bytes[80..112].*, .attempt = bytes[112..128].*, .bytes = std.mem.readInt(u64, bytes[128..136], .little) } else null,
            .last_lsn = std.mem.readInt(u64, bytes[56..64], .little),
            .last_timestamp_ns = std.mem.readInt(u64, bytes[64..72], .little),
            .present = @intCast(bytes[72]),
            .pending = @intCast(bytes[73] & 15),
            .named_pending = bytes[73] & 16 != 0,
        };
    }
    fn bits(self: Fact) u7 {
        return @as(u7, self.present) | (@as(u7, self.pending) << 3);
    }
};

/// Returns only a bounded borrowed payload; callers must validate Fact.decode.
pub fn inlineBody(bytes: []const u8) ?[]const u8 {
    if (bytes.len <= 184) return null;
    const canonical = std.mem.eql(u8, bytes[0..8], canonical_magic);
    if (!canonical and !std.mem.eql(u8, bytes[0..8], inline_magic)) return null;
    const base = std.mem.readInt(u32, bytes[8..12], .little);
    if (base != 80 and base != 120 and base != 136 and base != 144 and base != 184) return null;
    const length = std.mem.readInt(u32, bytes[12..16], .little);
    const header: usize = if (canonical) body_header_bytes else 0;
    if (length > max_inline_body_bytes or bytes.len != @max(185, 16 + base + header + length)) return null;
    if (!std.mem.allEqual(u8, bytes[16 + base + header + length ..], 0)) return null;
    if (canonical and (!std.mem.eql(u8, bytes[16 + base ..][0..8], "AFDBODY1") or std.mem.readInt(u64, bytes[24 + base ..][0..8], .little) != length)) return null;
    return bytes[16 + base + header ..][0..length];
}

/// Resolve a canonical body to a typed physical leaf locator while the cursor
/// still owns the verified bytes. Only scalar references escape that lifetime.
pub fn decodeRecord(record: tree.Cursor.Record) !Fact {
    var fact = try Fact.decode(record.value);
    if (!fact.canonical_body) return fact;
    if (inlineBody(record.value) == null) return error.InvalidDocumentFact;
    const origin = record.origin orelse return error.InvalidDocumentFact;
    if (origin.ref.height != 0) return error.InvalidDocumentFact;
    const base = std.mem.readInt(u32, record.value[8..12], .little);
    const offset = try std.math.add(u32, origin.value_offset, 16 + base);
    if (offset > origin.ref.bytes or fact.body.bytes > origin.ref.bytes - offset) return error.InvalidDocumentFact;
    fact.body.attempt = origin.ref.attempt;
    fact.body.pack = .{ .digest = origin.ref.artifactDigest(), .bytes = origin.ref.artifactBytes(), .offset = try std.math.add(u32, origin.ref.offset(), offset), .leaf_records = origin.ref.records, .leaf_digest = if (origin.ref.pack != null) origin.ref.digest else null, .leaf_bytes = if (origin.ref.pack != null) origin.ref.bytes else 0, .leaf_offset = origin.ref.offset() };
    fact.canonical_body = false;
    return fact;
}

pub fn readRecordBodyAlloc(a: Allocator, pages: *page_store.PageStore, record: tree.Cursor.Record) ![]u8 {
    _ = try Fact.decode(record.value);
    if (inlineBody(record.value)) |body| return a.dupe(u8, body);
    return readBodyAlloc(a, pages, (try decodeRecord(record)).body);
}

fn indexValue(bytes: []const u8) []const u8 {
    if (bytes.len > 184 and std.mem.eql(u8, bytes[0..8], canonical_magic)) return bytes;
    if (inlineBody(bytes) != null) return bytes[16..][0..std.mem.readInt(u32, bytes[8..12], .little)];
    return bytes;
}

pub const Root = struct {
    /// Payload ownership belongs to the request page store, never this copied
    /// semantic descriptor or a retained prepared-read entry.
    directory_len: u16 = 0,
    inline_records: bool = false,
    canonical_records: bool = false,
    packed_records: bool = false,
    inline_leaf_format: bool = false,
    domain: [32]u8,
    policy_fingerprint: [32]u8,
    wal_end_lsn: u64 = 0,
    page: ?tree.Ref = null,
    /// Ready-to-process documents ordered by (WAL LSN, document ID). New WAL
    /// arrivals cannot extend an existing scan cycle's immutable upper bound.
    pending_pages: [4]?tree.Ref = @splat(null),
    audit_page: ?tree.Ref = null,
    document_count: u64 = 0,
    /// Presence counters followed by pending counters, in Fact bit order.
    counts: [7]u64 = @splat(0),
    /// Named enrichment extension (#1791): documents whose named outputs
    /// still need generating, ordered like the stage pending pages. Encoded
    /// as `named_extension_bytes` after the base header, so roots of tables
    /// without named enrichments keep their exact bytes.
    named_format: bool = false,
    named_pending_page: ?tree.Ref = null,
    named_pending_count: u64 = 0,

    pub const named_extension_bytes = 120;

    pub const encoded_bytes = 576;
    pub const packed_header_bytes = 832;
    pub const max_encoded_bytes = packed_header_bytes + named_extension_bytes + 4096;
    pub const metadata_version = 12;
    pub const packed_metadata_version = 13;
    pub const inline_leaf_metadata_version = 14;
    pub fn eql(a: Root, b: Root) bool {
        if (!std.mem.eql(u8, &a.encode(), &b.encode())) return false;
        if (a.named_format != b.named_format or !std.mem.eql(u8, &a.encodeNamedExtension(), &b.encodeNamedExtension())) return false;
        if (!std.meta.eql(a.named_pending_page, b.named_pending_page)) return false;
        const left = [_]?tree.Ref{a.page} ++ a.pending_pages ++ [_]?tree.Ref{a.audit_page};
        const right = [_]?tree.Ref{b.page} ++ b.pending_pages ++ [_]?tree.Ref{b.audit_page};
        for (left, right) |l, r| if (!std.meta.eql(l, r)) return false;
        return true;
    }
    pub fn encode(self: Root) [encoded_bytes]u8 {
        var out = @as([encoded_bytes]u8, @splat(0));
        @memcpy(out[0..8], if (self.inline_leaf_format) "AFDFACTE" else if (self.packed_records) "AFDFACTD" else if (self.canonical_records) "AFDFACTC" else if (self.inline_records) "AFDFACTB" else "AFDFACTA");
        @memcpy(out[16..48], &self.domain);
        @memcpy(out[48..80], &self.policy_fingerprint);
        std.mem.writeInt(u64, out[80..88], self.wal_end_lsn, .little);
        std.mem.writeInt(u64, out[88..96], self.document_count, .little);
        for (self.counts, 0..) |count, i| std.mem.writeInt(u64, out[96 + i * 8 ..][0..8], count, .little);
        const pages = [_]?tree.Ref{self.page} ++ self.pending_pages ++ [_]?tree.Ref{self.audit_page};
        for (pages, 0..) |maybe_page, i| if (maybe_page) |page| {
            out[8] |= @as(u8, 1) << @intCast(i);
            const slot = out[152 + i * 64 ..][0..64];
            @memcpy(slot[0..32], &page.digest);
            @memcpy(slot[32..48], &page.attempt);
            std.mem.writeInt(u32, slot[48..52], page.bytes, .little);
            slot[52] = page.height;
            std.mem.writeInt(u64, slot[56..64], page.records, .little);
        };
        return out;
    }
    pub fn encodeNamedExtension(self: Root) [named_extension_bytes]u8 {
        var out: [named_extension_bytes]u8 = @splat(0);
        if (!self.named_format) return out;
        std.mem.writeInt(u64, out[8..16], self.named_pending_count, .little);
        if (self.named_pending_page) |page| {
            out[0] = 1;
            @memcpy(out[16..48], &page.digest);
            @memcpy(out[48..64], &page.attempt);
            std.mem.writeInt(u32, out[64..68], page.bytes, .little);
            out[68] = page.height;
            std.mem.writeInt(u64, out[72..80], page.records, .little);
            if (page.pack) |location| {
                @memcpy(out[80..112], &location.digest);
                std.mem.writeInt(u32, out[112..116], location.bytes, .little);
                std.mem.writeInt(u32, out[116..120], location.offset, .little);
            }
        }
        return out;
    }

    fn decodeNamedExtension(root: *Root, bytes: []const u8) !void {
        if (bytes.len != named_extension_bytes or bytes[0] > 1 or !std.mem.allEqual(u8, bytes[1..8], 0)) return error.InvalidDocumentFactsRoot;
        root.named_format = true;
        root.named_pending_count = std.mem.readInt(u64, bytes[8..16], .little);
        if (root.named_pending_count > root.document_count) return error.InvalidDocumentFactsRoot;
        if (bytes[0] == 0) {
            if (root.named_pending_count != 0 or !std.mem.allEqual(u8, bytes[16..], 0)) return error.InvalidDocumentFactsRoot;
            return;
        }
        if (!std.mem.allEqual(u8, bytes[69..72], 0)) return error.InvalidDocumentFactsRoot;
        var page: tree.Ref = .{
            .digest = bytes[16..48].*,
            .attempt = bytes[48..64].*,
            .bytes = std.mem.readInt(u32, bytes[64..68], .little),
            .height = bytes[68],
            .records = std.mem.readInt(u64, bytes[72..80], .little),
        };
        if (!std.mem.allEqual(u8, bytes[80..120], 0)) page.pack = .{ .digest = bytes[80..112].*, .bytes = std.mem.readInt(u32, bytes[112..116], .little), .offset = std.mem.readInt(u32, bytes[116..120], .little) };
        try page.validate();
        if (page.records != root.named_pending_count) return error.InvalidDocumentFactsRoot;
        root.named_pending_page = page;
    }

    /// Base header, named extension (when present), then directory.
    pub fn headerBytes(self: Root) usize {
        const base: usize = if (self.packed_records) packed_header_bytes else encoded_bytes;
        const extension: usize = if (self.named_format) named_extension_bytes else 0;
        return base + extension;
    }

    pub fn encodePackedHeader(self: Root) [packed_header_bytes]u8 {
        var out: [packed_header_bytes]u8 = @splat(0);
        @memcpy(out[0..encoded_bytes], &self.encode());
        const roots = [_]?tree.Ref{self.page} ++ self.pending_pages ++ [_]?tree.Ref{self.audit_page};
        for (roots, 0..) |optional, i| if (optional) |ref| if (ref.pack) |location| {
            const slot = out[encoded_bytes + i * 40 ..][0..40];
            @memcpy(slot[0..32], &location.digest);
            std.mem.writeInt(u32, slot[32..36], location.bytes, .little);
            std.mem.writeInt(u32, slot[36..40], location.offset, .little);
        };
        std.mem.writeInt(u32, out[816..820], self.directory_len, .little);
        return out;
    }
    pub fn decode(bytes: []const u8) !Root {
        const leaf_format = bytes.len >= 8 and std.mem.eql(u8, bytes[0..8], "AFDFACTE");
        const packed_format = leaf_format or (bytes.len >= 8 and std.mem.eql(u8, bytes[0..8], "AFDFACTD"));
        const header_size: usize = if (packed_format) packed_header_bytes else encoded_bytes;
        const legacy = bytes.len == 512 and (std.mem.eql(u8, bytes[0..8], "AFDFACT3") or std.mem.eql(u8, bytes[0..8], "AFDFACT4"));
        if (!legacy and (bytes.len < header_size or bytes.len > max_encoded_bytes or (!std.mem.eql(u8, bytes[0..8], "AFDFACT4") and !std.mem.eql(u8, bytes[0..8], "AFDFACT5") and !std.mem.eql(u8, bytes[0..8], "AFDFACT6") and !std.mem.eql(u8, bytes[0..8], "AFDFACT7") and !std.mem.eql(u8, bytes[0..8], "AFDFACT8") and !std.mem.eql(u8, bytes[0..8], "AFDFACT9") and !std.mem.eql(u8, bytes[0..8], "AFDFACTA") and !std.mem.eql(u8, bytes[0..8], "AFDFACTB") and !std.mem.eql(u8, bytes[0..8], "AFDFACTC") and !std.mem.eql(u8, bytes[0..8], "AFDFACTD") and !leaf_format))) return error.InvalidDocumentFactsRoot;
        const directory_len: usize = if (packed_format) std.mem.readInt(u32, bytes[816..820], .little) else 0;
        // A named extension follows the base header (unambiguous: unpacked
        // headers have exact sizes and packed ones record their directory).
        const named = !legacy and bytes.len == header_size + named_extension_bytes + directory_len;
        if (!legacy and (directory_len > 4096 or (bytes.len != header_size + directory_len and !named))) return error.InvalidDocumentFactsRoot;
        if (bytes[8] > (if (legacy) @as(u8, 31) else 63) or !std.mem.allEqual(u8, bytes[9..16], 0) or
            !std.mem.allEqual(u8, bytes[if (legacy) @as(usize, 472) else @as(usize, 536)..if (legacy) @as(usize, 512) else encoded_bytes], 0)) return error.InvalidDocumentFactsRoot;
        if (packed_format and !std.mem.allEqual(u8, bytes[820..packed_header_bytes], 0)) return error.InvalidDocumentFactsRoot;
        var root = Root{
            .inline_leaf_format = leaf_format,
            .inline_records = leaf_format or std.mem.eql(u8, bytes[0..8], "AFDFACTB") or std.mem.eql(u8, bytes[0..8], "AFDFACTC") or std.mem.eql(u8, bytes[0..8], "AFDFACTD"),
            .canonical_records = leaf_format or std.mem.eql(u8, bytes[0..8], "AFDFACTC") or std.mem.eql(u8, bytes[0..8], "AFDFACTD"),
            .packed_records = packed_format or std.mem.eql(u8, bytes[0..8], "AFDFACTD"),
            .domain = bytes[16..48].*,
            .policy_fingerprint = bytes[48..80].*,
            .wal_end_lsn = std.mem.readInt(u64, bytes[80..88], .little),
            .document_count = std.mem.readInt(u64, bytes[88..96], .little),
        };
        for (&root.counts, 0..) |*count, i| {
            count.* = std.mem.readInt(u64, bytes[96 + i * 8 ..][0..8], .little);
            if (count.* > root.document_count) return error.InvalidDocumentFactsRoot;
        }
        for (0..if (legacy) @as(usize, 5) else 6) |i| {
            const slot = bytes[152 + i * 64 ..][0..64];
            const count = if (i == 0 or i == 5) root.document_count else root.counts[2 + i];
            if (bytes[8] & (@as(u8, 1) << @intCast(i)) == 0) {
                if (count != 0 or !std.mem.allEqual(u8, slot, 0) or (packed_format and !std.mem.allEqual(u8, bytes[encoded_bytes + i * 40 ..][0..40], 0))) return error.InvalidDocumentFactsRoot;
                continue;
            }
            if (!std.mem.allEqual(u8, slot[53..56], 0)) return error.InvalidDocumentFactsRoot;
            var page: tree.Ref = .{
                .digest = slot[0..32].*,
                .attempt = slot[32..48].*,
                .bytes = std.mem.readInt(u32, slot[48..52], .little),
                .height = slot[52],
                .records = std.mem.readInt(u64, slot[56..64], .little),
            };
            if (packed_format) {
                const location = bytes[encoded_bytes + i * 40 ..][0..40];
                if (!std.mem.allEqual(u8, location, 0)) page.pack = .{ .digest = location[0..32].*, .bytes = std.mem.readInt(u32, location[32..36], .little), .offset = std.mem.readInt(u32, location[36..40], .little) };
            }
            try page.validate();
            if (page.records != count) return error.InvalidDocumentFactsRoot;
            if (i == 0) root.page = page else if (i == 5) root.audit_page = page else root.pending_pages[i - 1] = page;
        }
        if (named) try root.decodeNamedExtension(bytes[header_size..][0..named_extension_bytes]);
        const directory_start = header_size + (if (named) named_extension_bytes else @as(usize, 0));
        if (directory_len != 0) {
            const page = root.page orelse return error.InvalidDocumentFactsRoot;
            if ((!leaf_format and page.height == 0) or page.bytes != directory_len) return error.InvalidDocumentFactsRoot;
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(bytes[directory_start..], &digest, .{});
            if (!std.mem.eql(u8, &digest, &page.digest)) return error.ArtifactIntegrityMismatch;
            root.directory_len = @intCast(directory_len);
        }
        return root;
    }
};

pub fn lookup(alloc: Allocator, store: tree.Store, root: Root, id: []const u8) !?Fact {
    if (!std.mem.eql(u8, &root.domain, &store.domain)) return error.GraphPageDomainMismatch;
    var cursor = try tree.Cursor.init(alloc, store, root.page, id, null);
    defer cursor.deinit();
    const record = (try cursor.next()) orelse return null;
    if (!std.mem.eql(u8, record.key, id)) return null;
    if (!root.inline_records and inlineBody(record.value) != null) return error.InvalidDocumentFact;
    if (!root.canonical_records and (try Fact.decode(record.value)).canonical_body) return error.InvalidDocumentFact;
    const fact = try decodeRecord(record);
    if (fact.last_lsn > root.wal_end_lsn) return error.InvalidDocumentFact;
    return fact;
}

pub const PendingCursor = struct {
    cursor: tree.Cursor,
    stage_bit: u4,
    /// Walks the named-enrichment pending index instead of a stage's.
    named: bool = false,
    wal_end_lsn: u64,
    root: Root,
    scratch: ?[]u8 = null,
    pub fn deinit(self: *PendingCursor) void {
        if (self.scratch) |bytes| self.cursor.alloc.free(bytes);
        self.cursor.deinit();
    }
    /// Borrowed until next/deinit, with the same lifetime as a tree record.
    pub const Record = struct { key: []const u8, order_key: []const u8, value: []const u8 };

    pub fn next(self: *PendingCursor) !?Record {
        if (self.scratch) |bytes| self.cursor.alloc.free(bytes);
        self.scratch = null;
        const record = (try self.cursor.next()) orelse return null;
        const fact = try Fact.decode(record.value);
        if ((self.stage_bit != 0 and fact.pending & self.stage_bit == 0) or (self.named and !fact.named_pending) or fact.last_lsn > self.wal_end_lsn or
            record.key.len <= 8 or record.key.len > max_pending_key_bytes or
            std.mem.readInt(u64, record.key[0..8], .big) != fact.last_lsn) return error.InvalidDocumentFact;
        if (fact.canonical_body) {
            const resolved = (try lookup(self.cursor.alloc, self.cursor.store, self.root, record.key[8..])) orelse return error.InvalidDocumentFact;
            if (resolved.last_lsn != fact.last_lsn or !std.mem.eql(u8, &resolved.body.digest, &fact.body.digest)) return error.DocumentFactsSourceChanged;
            self.scratch = try resolved.encodeAlloc(self.cursor.alloc);
        }
        return .{ .key = record.key[8..], .order_key = record.key, .value = self.scratch orelse record.value };
    }
};

pub fn pendingCursor(alloc: Allocator, store: tree.Store, root: Root, stage_index: usize, lower: []const u8) !PendingCursor {
    if (stage_index >= 4) return error.InvalidEnrichmentStage;
    if (!std.mem.eql(u8, &root.domain, &store.domain)) return error.GraphPageDomainMismatch;
    const page = root.pending_pages[stage_index];
    if ((if (page) |ref| ref.records else @as(u64, 0)) != root.counts[3 + stage_index]) return error.InvalidDocumentFactsRoot;
    return .{
        .cursor = try tree.Cursor.init(alloc, store, page, lower, null),
        .stage_bit = @as(u4, 1) << @intCast(stage_index),
        .wal_end_lsn = root.wal_end_lsn,
        .root = root,
    };
}

/// Documents whose named enrichment outputs still need generating, in
/// (WAL LSN, document ID) order from `lower`.
pub fn namedPendingCursor(alloc: Allocator, store: tree.Store, root: Root, lower: []const u8) !PendingCursor {
    if (!root.named_format) return error.InvalidEnrichmentStage;
    if (!std.mem.eql(u8, &root.domain, &store.domain)) return error.GraphPageDomainMismatch;
    if ((if (root.named_pending_page) |ref| ref.records else @as(u64, 0)) != root.named_pending_count) return error.InvalidDocumentFactsRoot;
    return .{
        .cursor = try tree.Cursor.init(alloc, store, root.named_pending_page, lower, null),
        .stage_bit = 0,
        .named = true,
        .wal_end_lsn = root.wal_end_lsn,
        .root = root,
    };
}

/// The named-pending entry at `rank`: bounds a finite worker cycle.
pub fn namedPendingCursorAtRank(alloc: Allocator, store: tree.Store, root: Root, rank: u64) !PendingCursor {
    if (!root.named_format) return error.InvalidEnrichmentStage;
    if (!std.mem.eql(u8, &root.domain, &store.domain)) return error.GraphPageDomainMismatch;
    if ((if (root.named_pending_page) |ref| ref.records else @as(u64, 0)) != root.named_pending_count) return error.InvalidDocumentFactsRoot;
    return .{
        .cursor = try tree.Cursor.initAtRank(alloc, store, root.named_pending_page, rank),
        .stage_bit = 0,
        .named = true,
        .wal_end_lsn = root.wal_end_lsn,
        .root = root,
    };
}

pub fn pendingCursorAtRank(alloc: Allocator, store: tree.Store, root: Root, stage_index: usize, rank: u64) !PendingCursor {
    if (stage_index >= 4) return error.InvalidEnrichmentStage;
    if (!std.mem.eql(u8, &root.domain, &store.domain)) return error.GraphPageDomainMismatch;
    const page = root.pending_pages[stage_index];
    if ((if (page) |ref| ref.records else @as(u64, 0)) != root.counts[3 + stage_index]) return error.InvalidDocumentFactsRoot;
    return .{
        .cursor = try tree.Cursor.initAtRank(alloc, store, page, rank),
        .stage_bit = @as(u4, 1) << @intCast(stage_index),
        .wal_end_lsn = root.wal_end_lsn,
        .root = root,
    };
}

/// All facts ordered by WAL position. A captured upper key excludes later
/// arrivals regardless of their document IDs, across publication HEAD changes.
pub fn mediaCursor(a: Allocator, store: tree.Store, root: Root, lower: []const u8, rank: ?u64) !PendingCursor {
    if ((if (root.audit_page) |page| page.records else @as(u64, 0)) != root.document_count) return error.InvalidDocumentFactsRoot;
    if (!std.mem.eql(u8, &root.domain, &store.domain)) return error.GraphPageDomainMismatch;
    if (lower.len != 0 and (lower.len <= 8 or lower.len > max_pending_key_bytes)) return error.InvalidEnrichmentStageProgress;
    return .{ .cursor = if (rank) |value| try tree.Cursor.initAtRank(a, store, root.audit_page, value) else try tree.Cursor.init(a, store, root.audit_page, lower, null), .stage_bit = 0, .wal_end_lsn = root.wal_end_lsn, .root = root };
}

pub const Replacement = struct { id: []const u8, value: ?Fact };
pub const Plan = struct {
    alloc: Allocator,
    source: Root,
    next: Root,
    changes: []tree.Mutation,
    /// Own ordering keys; values borrow the corresponding primary changes.
    pending_changes: [5][]tree.Mutation,
    /// Named-enrichment pending index changes (`Root.named_pending_page`).
    named_changes: []tree.Mutation = &.{},

    pub fn deinit(self: *Plan) void {
        for (self.pending_changes) |changes| {
            for (changes) |change| self.alloc.free(change.key);
            self.alloc.free(changes);
        }
        for (self.named_changes) |change| self.alloc.free(change.key);
        if (self.named_changes.len != 0) self.alloc.free(self.named_changes);
        for (self.changes) |change| {
            self.alloc.free(change.key);
            if (change.value) |value| self.alloc.free(value);
        }
        self.alloc.free(self.changes);
        self.* = undefined;
    }
    pub fn publish(self: *const Plan, store: tree.Store, current: Root) !Root {
        if (!current.eql(self.source)) return error.DocumentFactsSourceChanged;
        if (!std.mem.eql(u8, &store.domain, &current.domain)) return error.GraphPageDomainMismatch;
        // Primary and scheduling trees form one unpublished forest. Buffer
        // independent COW pages across that forest and flush before its root
        // can escape. Reads of newly built paths resolve through the buffer.
        var backing = store;
        if (!self.next.packed_records) backing.pack_many = null;
        var writes = tree.Forest{ .alloc = self.alloc, .underlying = backing };
        defer writes.deinit();
        const batched = writes.store();
        var next = self.next;
        next.directory_len = 0;
        next.page = try tree.apply(self.alloc, batched, current.page, self.changes);
        for (&next.pending_pages, current.pending_pages, self.pending_changes[0..4], 0..) |*page, prior, changes, i| {
            // Identical pending sets often cover every enabled stage during
            // bootstrap. Share their immutable result, not repeated PUTs.
            const shared = for (0..i) |j| {
                if (std.meta.eql(prior, current.pending_pages[j]) and sameChanges(changes, self.pending_changes[j])) break j;
            } else null;
            page.* = if (shared) |j| next.pending_pages[j] else try applyIndex(self.alloc, batched, prior, changes);
        }
        const shared_audit = for (0..4) |i| {
            if (std.meta.eql(current.audit_page, current.pending_pages[i]) and sameChanges(self.pending_changes[4], self.pending_changes[i])) break i;
        } else null;
        next.audit_page = if (shared_audit) |i| next.pending_pages[i] else try applyIndex(self.alloc, batched, current.audit_page, self.pending_changes[4]);
        if (next.named_format) next.named_pending_page = try applyIndex(self.alloc, batched, current.named_pending_page, self.named_changes);
        if (next.packed_records) _ = try Root.decode(&next.encodePackedHeader()) else _ = try Root.decode(&next.encode());
        if ((if (next.named_pending_page) |ref| ref.records else @as(u64, 0)) != next.named_pending_count) return error.InvalidDocumentFactsRoot;
        var roots = [_]?tree.Ref{next.page} ++ next.pending_pages ++ [_]?tree.Ref{ next.audit_page, next.named_pending_page };
        try writes.finish(&roots);
        next.page = roots[0];
        @memcpy(&next.pending_pages, roots[1..5]);
        next.audit_page = roots[5];
        next.named_pending_page = roots[6];
        return next;
    }
};

fn applyIndex(a: Allocator, store: tree.Store, prior: ?tree.Ref, changes: []const tree.Mutation) !?tree.Ref {
    const normalized = try a.dupe(tree.Mutation, changes);
    defer a.free(normalized);
    var owned = std.ArrayList([]u8).empty;
    defer {
        for (owned.items) |bytes| a.free(bytes);
        owned.deinit(a);
    }
    for (normalized) |*change| if (change.value) |value| {
        const fact = try Fact.decode(value);
        if (!fact.canonical_body) continue;
        if (inlineBody(value) == null) return error.InvalidDocumentFact;
        const base = std.mem.readInt(u32, value[8..12], .little);
        const bytes = try a.alloc(u8, 16 + base);
        @memset(bytes[0..16], 0);
        @memcpy(bytes[0..8], canonical_reference_magic);
        @memcpy(bytes[16..], value[16..][0..base]);
        errdefer a.free(bytes);
        try owned.append(a, bytes);
        change.value = bytes;
    };
    return tree.apply(a, store, prior, normalized);
}

fn sameChanges(a: []const tree.Mutation, b: []const tree.Mutation) bool {
    if (a.len != b.len) return false;
    for (a, b) |lhs, rhs| {
        if (!std.mem.eql(u8, lhs.key, rhs.key)) return false;
        if ((lhs.value == null) != (rhs.value == null)) return false;
        if (lhs.value) |value| if (!std.mem.eql(u8, value, rhs.value.?)) return false;
    }
    return true;
}

pub fn planAlloc(alloc: Allocator, store: tree.Store, source: Root, replacements: []const Replacement, next_wal_lsn: u64) !Plan {
    if (next_wal_lsn < source.wal_end_lsn) return error.DocumentFactsSourceChanged;
    if (!std.mem.eql(u8, &store.domain, &source.domain)) return error.GraphPageDomainMismatch;
    var changes = std.ArrayListUnmanaged(tree.Mutation).empty;
    errdefer {
        for (changes.items) |change| {
            alloc.free(change.key);
            if (change.value) |value| alloc.free(value);
        }
        changes.deinit(alloc);
    }
    var next = source;
    var pending: [5]std.ArrayListUnmanaged(tree.Mutation) = @splat(.empty);
    defer for (&pending) |*items| {
        for (items.items) |change| alloc.free(change.key);
        items.deinit(alloc);
    };
    var named = std.ArrayListUnmanaged(tree.Mutation).empty;
    defer {
        for (named.items) |change| alloc.free(change.key);
        named.deinit(alloc);
    }
    next.wal_end_lsn = next_wal_lsn;
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(alloc);
    for (replacements) |replacement| {
        try store.check(store.ptr);
        if (replacement.id.len == 0 or replacement.id.len > max_document_id_bytes) return error.InvalidDocumentFact;
        const slot = try seen.getOrPut(alloc, replacement.id);
        if (slot.found_existing) return error.DuplicateDocumentFactReplacement;
        const prior = try lookup(alloc, store, source, replacement.id);
        if (prior) |fact| {
            if (next.document_count == 0) return error.InvalidDocumentFactsRoot;
            next.document_count -= 1;
            for (&next.counts, 0..) |*count, i| if (fact.bits() & (@as(u7, 1) << @intCast(i)) != 0) {
                if (count.* == 0) return error.InvalidDocumentFactsRoot;
                count.* -= 1;
            };
            if (fact.named_pending) {
                if (next.named_pending_count == 0) return error.InvalidDocumentFactsRoot;
                next.named_pending_count -= 1;
            }
        }
        if (replacement.value) |fact| {
            next.inline_records = next.inline_records or fact.inline_payload != null;
            next.canonical_records = next.canonical_records or fact.canonical_body or (if (fact.body.pack) |pack| pack.leaf_records != 0 else false);
            if (fact.last_lsn > next_wal_lsn) return error.DocumentFactsSourceChanged;
            next.document_count = std.math.add(u64, next.document_count, 1) catch return error.InvalidDocumentFactsRoot;
            for (&next.counts, 0..) |*count, i| if (fact.bits() & (@as(u7, 1) << @intCast(i)) != 0) {
                count.* += 1;
            };
            if (fact.named_pending) {
                // Only a root with the named extension indexes it.
                if (!next.named_format) return error.InvalidDocumentFact;
                next.named_pending_count += 1;
            }
        }
        const value = value: {
            const key = try alloc.dupe(u8, replacement.id);
            errdefer alloc.free(key);
            const bytes = if (replacement.value) |fact| try fact.encodeAlloc(alloc) else null;
            errdefer if (bytes) |owned| alloc.free(owned);
            try changes.append(alloc, .{ .key = key, .value = bytes });
            break :value bytes;
        };
        if (prior) |fact| if (replacement.value == null or fact.last_lsn != replacement.value.?.last_lsn)
            try appendPendingChange(alloc, &pending[4], fact.last_lsn, replacement.id, null);
        if (replacement.value) |fact| try appendPendingChange(alloc, &pending[4], fact.last_lsn, replacement.id, if (value) |bytes| indexValue(bytes) else null);
        // The main change now owns these bytes, including on a later error.
        for (0..4) |i| {
            const items = &pending[i];
            const bit = @as(u4, 1) << @intCast(i);
            const was_pending = if (prior) |fact| fact.pending & bit != 0 else false;
            const is_pending = if (replacement.value) |fact| fact.pending & bit != 0 else false;
            if (was_pending and (!is_pending or prior.?.last_lsn != replacement.value.?.last_lsn))
                try appendPendingChange(alloc, items, prior.?.last_lsn, replacement.id, null);
            if (is_pending)
                try appendPendingChange(alloc, items, replacement.value.?.last_lsn, replacement.id, if (value) |bytes| indexValue(bytes) else null);
        }
        {
            const was_pending = if (prior) |fact| fact.named_pending else false;
            const is_pending = if (replacement.value) |fact| fact.named_pending else false;
            if (was_pending and (!is_pending or prior.?.last_lsn != replacement.value.?.last_lsn))
                try appendPendingChange(alloc, &named, prior.?.last_lsn, replacement.id, null);
            if (is_pending)
                try appendPendingChange(alloc, &named, replacement.value.?.last_lsn, replacement.id, if (value) |bytes| indexValue(bytes) else null);
        }
    }
    std.mem.sort(tree.Mutation, changes.items, {}, struct {
        fn less(_: void, a: tree.Mutation, b: tree.Mutation) bool {
            return std.mem.order(u8, a.key, b.key) == .lt;
        }
    }.less);
    for (&pending) |*items| std.mem.sort(tree.Mutation, items.items, {}, struct {
        fn less(_: void, a: tree.Mutation, b: tree.Mutation) bool {
            return std.mem.order(u8, a.key, b.key) == .lt;
        }
    }.less);
    std.mem.sort(tree.Mutation, named.items, {}, struct {
        fn less(_: void, a: tree.Mutation, b: tree.Mutation) bool {
            return std.mem.order(u8, a.key, b.key) == .lt;
        }
    }.less);
    var pending_changes: [5][]tree.Mutation = @splat(&.{});
    errdefer for (pending_changes) |items| {
        for (items) |change| alloc.free(change.key);
        alloc.free(items);
    };
    for (&pending_changes, &pending) |*owned, *items| owned.* = try items.toOwnedSlice(alloc);
    const named_changes = try named.toOwnedSlice(alloc);
    errdefer {
        for (named_changes) |change| alloc.free(change.key);
        alloc.free(named_changes);
    }
    return .{ .alloc = alloc, .source = source, .next = next, .changes = try changes.toOwnedSlice(alloc), .pending_changes = pending_changes, .named_changes = named_changes };
}

fn appendPendingChange(alloc: Allocator, changes: *std.ArrayListUnmanaged(tree.Mutation), lsn: u64, id: []const u8, value: ?[]const u8) !void {
    const key = try pendingOrderKeyAlloc(alloc, lsn, id);
    errdefer alloc.free(key);
    try changes.append(alloc, .{ .key = key, .value = value });
}

pub const body_header_bytes = 16;

pub fn bodyDigest(bytes: []const u8) [32]u8 {
    var header: [body_header_bytes]u8 = undefined;
    @memcpy(header[0..8], "AFDBODY1");
    std.mem.writeInt(u64, header[8..16], bytes.len, .little);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(&header);
    hash.update(bytes);
    return hash.finalResult();
}

/// Only flagged bodies need this dependency walk. Ordinary documents retain
/// the existing metadata-only GC path. Links stay in the namespace's fact-body
/// domain and every referenced envelope is length/digest verified before use.
pub fn mediaCheckpointParent(a: Allocator, body: []const u8) !?BodyRef {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    const state = parsed.value.object.get("_enrichment") orelse return null;
    if (state != .object) return null;
    const group = state.object.get("chunk_embeddings_checkpoint") orelse return null;
    if (group != .object) return error.InvalidDocumentBody;
    const version = group.object.get("format") orelse return error.InvalidDocumentBody;
    if (version != .integer or (version.integer != 1 and version.integer != 2)) return error.InvalidDocumentBody;
    const parent = group.object.get("parent") orelse return null;
    if (parent == .null) return null;
    return try std.json.parseFromValueLeaky(BodyRef, parsed.arena.allocator(), parent, .{});
}

pub fn putBody(alloc: Allocator, pages: *page_store.PageStore, bytes: []const u8) !BodyRef {
    try pages.cancellation.check();
    const len = std.math.add(usize, bytes.len, body_header_bytes) catch return error.ArtifactTooLarge;
    if (len > pages.remaining_write_bytes.*) return error.GraphPageWriteBudgetExceeded;
    const encoded = try alloc.alloc(u8, len);
    defer alloc.free(encoded);
    @memcpy(encoded[0..8], "AFDBODY1");
    std.mem.writeInt(u64, encoded[8..16], bytes.len, .little);
    @memcpy(encoded[16..], bytes);
    return putEncoded(pages, encoded);
}

/// Publish a bounded set of independent immutable bodies before their facts.
/// Their encoding and identity are unchanged; collection needs no new format.
pub fn putBodies(alloc: Allocator, pages: *page_store.PageStore, bodies: []const []const u8) !void {
    if (bodies.len == 0) return;
    if (bodies.len > 8) return error.InvalidObjectBatch;
    if (pages.artifacts.vtable.put_scoped_many == null) {
        for (bodies) |body| _ = try putBody(alloc, pages, body);
        return;
    }
    var payloads: [8][]u8 = undefined;
    var initialized: usize = 0;
    defer for (payloads[0..initialized]) |bytes| alloc.free(bytes);
    var total: u64 = 0;
    for (bodies, payloads[0..bodies.len]) |body, *payload| {
        try pages.cancellation.check();
        const len = try std.math.add(usize, body.len, body_header_bytes);
        total = try std.math.add(u64, total, len);
        if (total > pages.remaining_write_bytes.*) return error.GraphPageWriteBudgetExceeded;
        payload.* = try alloc.alloc(u8, len);
        initialized += 1;
        @memcpy(payload.*[0..8], "AFDBODY1");
        std.mem.writeInt(u64, payload.*[8..16], body.len, .little);
        @memcpy(payload.*[16..], body);
    }
    pages.remaining_write_bytes.* -= total;
    const metadata = try pages.artifacts.putScopedMany(.{ .domain = pages.domain, .attempt = pages.attempt }, payloads[0..bodies.len], pages.cancellation);
    defer {
        for (metadata) |*item| item.deinit(pages.artifacts.allocator);
        pages.artifacts.allocator.free(metadata);
    }
    for (metadata, payloads[0..bodies.len]) |item, payload| try artifacts.validatePayloadSha256WithCancellation(payload, item.checksum, pages.cancellation);
}

fn putEncoded(pages: *page_store.PageStore, bytes: []const u8) !BodyRef {
    if (bytes.len > pages.remaining_write_bytes.*) return error.GraphPageWriteBudgetExceeded;
    pages.remaining_write_bytes.* -= bytes.len;
    var metadata = try pages.artifacts.putScoped(.{ .domain = pages.domain, .attempt = pages.attempt }, bytes, pages.cancellation);
    defer metadata.deinit(pages.artifacts.allocator);
    const ref = BodyRef{ .digest = try artifacts.sha256DigestFromChecksum(metadata.checksum), .attempt = pages.attempt, .bytes = bytes.len };
    if (metadata.byte_len != bytes.len or !std.mem.eql(u8, metadata.artifact_id, &try ref.identity(pages.domain))) return error.ArtifactIntegrityMismatch;
    try artifacts.validatePayloadSha256WithCancellation(bytes, metadata.checksum, pages.cancellation);
    return ref;
}

pub fn putBodyPack(alloc: Allocator, pages: *page_store.PageStore, bodies: []const []const u8, output: []BodyRef) !void {
    if (bodies.len == 0 or bodies.len > 8 or output.len != bodies.len) return error.InvalidObjectBatch;
    var size: usize = 16;
    for (bodies) |body| size = try std.math.add(usize, size, try std.math.add(usize, body.len, body_header_bytes));
    if (size > max_body_pack_bytes) return error.ArtifactTooLarge;
    const encoded = try alloc.alloc(u8, size);
    defer alloc.free(encoded);
    @memcpy(encoded[0..8], "AFDBPAK1");
    std.mem.writeInt(u64, encoded[8..16], bodies.len, .little);
    var offset: usize = 16;
    for (bodies) |body| {
        @memcpy(encoded[offset..][0..8], "AFDBODY1");
        std.mem.writeInt(u64, encoded[offset + 8 ..][0..8], body.len, .little);
        @memcpy(encoded[offset + 16 ..][0..body.len], body);
        offset += body_header_bytes + body.len;
    }
    const uploaded = try putEncoded(pages, encoded);
    offset = 16;
    for (bodies, output) |body, *ref| {
        ref.* = .{ .digest = bodyDigest(body), .attempt = pages.attempt, .bytes = body.len + body_header_bytes, .pack = .{ .digest = uploaded.digest, .bytes = @intCast(size), .offset = @intCast(offset) } };
        offset += body_header_bytes + body.len;
    }
}

/// Compact checkpoint payloads live inside the authenticated body envelope.
/// The base is always a plain published source body, so reconstruction never
/// walks the output ancestry or accumulates another copy of the source.
pub const CheckpointBody = struct {
    base: BodyRef,
    patch: std.json.Value,
    source_input_bytes: ?u64 = null,
};
// A self-contained internal WAL body, not a stored dependency chain. Only
// worker-owned mutation kind 4 may supply resource provenance; public writes
// always begin a new source admission and cannot forge it through JSON.
pub const enriched_magic = "AFDEN001";
pub fn isEnrichedBody(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, enriched_magic);
}
pub fn isInternalBody(bytes: []const u8) bool {
    return isCheckpointBody(bytes) or isEnrichedBody(bytes);
}
pub fn encodeEnrichedBodyAlloc(a: Allocator, body: []const u8, source_input_bytes: u64) ![]u8 {
    const bytes = try a.alloc(u8, 16 + body.len);
    @memcpy(bytes[0..8], enriched_magic);
    std.mem.writeInt(u64, bytes[8..16], source_input_bytes, .little);
    @memcpy(bytes[16..], body);
    return bytes;
}
pub fn parseEnrichedBody(bytes: []const u8) !struct { body: []const u8, source_input_bytes: u64 } {
    if (bytes.len < 16 or !isEnrichedBody(bytes) or isInternalBody(bytes[16..])) return error.InvalidDocumentBody;
    return .{ .body = bytes[16..], .source_input_bytes = std.mem.readInt(u64, bytes[8..16], .little) };
}
pub const checkpoint_magic = "AFDCP001";
pub fn isCheckpointBody(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, checkpoint_magic);
}
pub fn parseCheckpointBody(a: Allocator, bytes: []const u8) !std.json.Parsed(CheckpointBody) {
    if (!isCheckpointBody(bytes)) return error.InvalidDocumentBody;
    return std.json.parseFromSlice(CheckpointBody, a, bytes[checkpoint_magic.len..], .{});
}
pub const media_fields = [_][]const u8{ "_enrichment", "chunk_embeddings", "chunk_preview", "media_outputs", "transcript", "transcript_spans" };
pub fn encodeCheckpointBodyAlloc(a: Allocator, base: BodyRef, document: []const u8) ![]u8 {
    return encodeCheckpointWithInputAlloc(a, base, document, null);
}
pub fn encodeCheckpointWithInputAlloc(a: Allocator, base: BodyRef, document: []const u8, source_input_bytes: ?u64) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, document, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidDocumentBody;
    const scratch = parsed.arena.allocator();
    var patch = std.json.Value{ .object = .empty };
    for (media_fields) |name| if (parsed.value.object.get(name)) |value| try patch.object.put(scratch, name, value);
    const encoded = try std.json.Stringify.valueAlloc(a, CheckpointBody{ .base = base, .patch = patch, .source_input_bytes = source_input_bytes }, .{ .emit_null_optional_fields = false });
    defer a.free(encoded);
    return std.mem.concat(a, u8, &.{ checkpoint_magic, encoded });
}
pub fn resolveCheckpointBodyAlloc(a: Allocator, pages: *page_store.PageStore, bytes: []const u8) ![]u8 {
    return resolveCheckpointSelectedAlloc(a, pages, bytes, true);
}
/// Enrichment resumes the compact cursor directly; ordinary readers and
/// builders materialize repair overlays without losing healthy vector rows.
pub fn resolveCheckpointStateAlloc(a: Allocator, pages: *page_store.PageStore, bytes: []const u8) ![]u8 {
    return resolveCheckpointSelectedAlloc(a, pages, bytes, false);
}
fn resolveCheckpointSelectedAlloc(a: Allocator, pages: *page_store.PageStore, bytes: []const u8, materialize: bool) ![]u8 {
    var descriptor = try parseCheckpointBody(a, bytes);
    defer descriptor.deinit();
    // Nested bases are forbidden: unrelated stages/upserts collapse to a new
    // plain snapshot before the next media checkpoint starts.
    const source = try readStoredBodyAlloc(a, pages, descriptor.value.base);
    defer a.free(source);
    if (isCheckpointBody(source)) return error.InvalidDocumentBody;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, source, .{});
    defer parsed.deinit();
    if (parsed.value != .object or descriptor.value.patch != .object) return error.InvalidDocumentBody;
    var baseline = std.json.Value{ .object = .empty };
    for (media_fields[1..]) |name| if (parsed.value.object.get(name)) |value| try baseline.object.put(parsed.arena.allocator(), name, value);
    for (media_fields) |name| _ = parsed.value.object.swapRemove(name);
    var it = descriptor.value.patch.object.iterator();
    while (it.next()) |entry| {
        var allowed = false;
        for (media_fields) |name| if (std.mem.eql(u8, name, entry.key_ptr.*)) {
            allowed = true;
            break;
        };
        if (!allowed) return error.InvalidDocumentBody;
        try parsed.value.object.put(parsed.arena.allocator(), entry.key_ptr.*, entry.value_ptr.*);
    }
    const repair = repairCheckpoint(parsed.value);
    if (repair) {
        const checkpoint = @import("../enrichment/media_checkpoint.zig");
        if (try checkpoint.get(parsed.arena.allocator(), parsed.value)) |group| if (group.repair_base) |base| {
            if (!std.meta.eql(base, descriptor.value.base)) return error.InvalidMediaCheckpoint;
            if (materialize) {
                try checkpoint.expandRepairView(parsed.arena.allocator(), .{ .allocator = a, .pages = pages, .previous = base, .key_digest = group.key_digest }, &parsed.value, baseline);
            } else {
                // A resuming worker borrows the original accepted receipts for
                // selective masks. The group cursor owns the repaired prefix.
                var fields = baseline.object.iterator();
                while (fields.next()) |entry| try parsed.value.object.put(parsed.arena.allocator(), entry.key_ptr.*, entry.value_ptr.*);
            }
        };
    }
    return std.json.Stringify.valueAlloc(a, parsed.value, .{});
}
fn repairCheckpoint(document: std.json.Value) bool {
    if (document != .object) return false;
    const state = document.object.get("_enrichment") orelse return false;
    if (state != .object) return false;
    const group = state.object.get("chunk_embeddings_checkpoint") orelse return false;
    if (group != .object) return false;
    if (group.object.get("repair_base")) |base| if (base != .null) return true;
    if (group.object.get("format")) |format| return format == .integer and format.integer == 2;
    return false;
}

pub fn readBodyAlloc(a: Allocator, pages: *page_store.PageStore, ref: BodyRef) ![]u8 {
    const bytes = try readStoredBodyAlloc(a, pages, ref);
    if (!isCheckpointBody(bytes)) return bytes;
    defer a.free(bytes);
    return resolveCheckpointBodyAlloc(a, pages, bytes);
}
/// Reuse the operation-local authenticated page cache for leaf-backed bodies.
/// Checkpoint and ordinary external bodies retain their existing resolution.
pub fn readBodyWithStoreAlloc(a: Allocator, pages: *page_store.PageStore, store: tree.Store, ref: BodyRef) ![]u8 {
    if (ref.pack) |pack| if (pack.leaf_records != 0) {
        var leaf = try tree.readPage(a, store, try leafBodyRef(ref));
        defer leaf.deinit(a);
        return readCanonicalLeafBodyAlloc(a, leaf, ref);
    };
    return readBodyAlloc(a, pages, ref);
}

/// Closure needs only output pages; it must never rehydrate their source.
pub fn readCheckpointPageAlloc(a: Allocator, pages: *page_store.PageStore, ref: BodyRef) ![]u8 {
    const bytes = try readStoredBodyAlloc(a, pages, ref);
    if (!isCheckpointBody(bytes)) return bytes; // pre-compact-format ancestors
    defer a.free(bytes);
    var descriptor = try parseCheckpointBody(a, bytes);
    defer descriptor.deinit();
    return std.json.Stringify.valueAlloc(a, descriptor.value.patch, .{});
}

pub fn leafBodyRef(ref: BodyRef) !tree.Ref {
    const pack = ref.pack orelse return error.InvalidDocumentFact;
    if (pack.leaf_records == 0) return error.InvalidDocumentFact;
    const result = tree.Ref{ .digest = pack.leaf_digest orelse pack.digest, .attempt = ref.attempt, .bytes = if (pack.leaf_digest != null) pack.leaf_bytes else pack.bytes, .height = 0, .records = pack.leaf_records, .pack = if (pack.leaf_digest != null) .{ .digest = pack.digest, .bytes = pack.bytes, .offset = pack.leaf_offset } else null };
    if (pack.offset < result.offset() or pack.offset - result.offset() < body_header_bytes or pack.offset - result.offset() > result.bytes or ref.bytes > result.bytes - (pack.offset - result.offset())) return error.InvalidDocumentFact;
    try result.validate();
    return result;
}
pub fn readCanonicalLeafBodyAlloc(alloc: Allocator, leaf: tree.Page, ref: BodyRef) ![]u8 {
    const pack = ref.pack orelse return error.InvalidDocumentFact;
    if (!(try leafBodyRef(ref)).eql(leaf.ref)) return error.InvalidDocumentFact;
    for (leaf.entries) |entry| {
        const value = entry.value;
        if (value.len <= 184 or !std.mem.eql(u8, value[0..8], canonical_magic)) continue;
        const fact = try Fact.decode(value);
        const base = std.mem.readInt(u32, value[8..12], .little);
        const address = @intFromPtr(value.ptr) + 16 + base;
        const start = @intFromPtr(leaf.bytes.ptr);
        if (address < start or address - start != pack.offset - leaf.ref.offset() or fact.body.bytes != ref.bytes or !std.mem.eql(u8, &fact.body.digest, &ref.digest)) continue;
        return alloc.dupe(u8, inlineBody(value).?);
    }
    return error.InvalidDocumentBody;
}

pub fn readStoredBodyAlloc(alloc: Allocator, pages: *page_store.PageStore, ref: BodyRef) ![]u8 {
    const id = try ref.identity(pages.domain);
    if (ref.pack) |pack| {
        if (pack.bytes > (if (pack.leaf_records != 0) @as(u32, tree.max_page_bytes) else @as(u32, max_body_pack_bytes)) or pack.offset < 16 or pack.offset > pack.bytes or ref.bytes < body_header_bytes or ref.bytes > pack.bytes - pack.offset) return error.InvalidDocumentFact;
        const encoded = if (pages.read_cache) |cache|
            try cache.read(cache.ptr, alloc, pages.artifacts, .{ .kind = .document_facts, .artifact_id = &id, .checksum = id[7..71], .byte_len = pack.bytes }, 0, pack.bytes, pack.digest, pages.cancellation, pages.remaining_read_bytes)
        else value: {
            try artifacts.chargeReadBudget(pages.remaining_read_bytes, pack.bytes);
            break :value try pages.artifacts.getRangeAllocWithCancellationUsingAllocator(alloc, &id, 0, pack.bytes, pages.cancellation);
        };
        defer alloc.free(encoded);
        if (encoded.len != pack.bytes) return error.ArtifactIntegrityMismatch;
        try artifacts.validatePayloadSha256WithCancellation(encoded, id[7..71], pages.cancellation);
        if (pack.leaf_records != 0) {
            const leaf_ref = try leafBodyRef(ref);
            var leaf = try tree.decodePage(alloc, pages.domain, leaf_ref, try alloc.dupe(u8, encoded[leaf_ref.offset()..][0..leaf_ref.bytes]));
            defer leaf.deinit(alloc);
            return readCanonicalLeafBodyAlloc(alloc, leaf, ref);
        }
        if (!std.mem.eql(u8, encoded[0..8], "AFDBPAK1") or std.mem.readInt(u64, encoded[8..16], .little) == 0 or std.mem.readInt(u64, encoded[8..16], .little) > 8) return error.InvalidDocumentBody;
        const body = encoded[pack.offset..][0..@intCast(ref.bytes)];
        try artifacts.validatePayloadSha256WithCancellation(body, &std.fmt.bytesToHex(ref.digest, .lower), pages.cancellation);
        if (!std.mem.eql(u8, body[0..8], "AFDBODY1") or std.mem.readInt(u64, body[8..16], .little) != body.len - body_header_bytes) return error.InvalidDocumentBody;
        return alloc.dupe(u8, body[body_header_bytes..]);
    }
    const len = std.math.cast(usize, ref.bytes) orelse return error.ArtifactReadBudgetExceeded;
    const bytes = if (pages.read_cache) |cache|
        try cache.read(cache.ptr, alloc, pages.artifacts, .{ .kind = .document_facts, .artifact_id = &id, .checksum = id[7..71], .byte_len = ref.bytes }, 0, len, ref.digest, pages.cancellation, pages.remaining_read_bytes)
    else bytes: {
        try artifacts.chargeReadBudget(pages.remaining_read_bytes, ref.bytes);
        break :bytes try pages.artifacts.getRangeAllocWithCancellationUsingAllocator(alloc, &id, 0, len, pages.cancellation);
    };
    errdefer alloc.free(bytes);
    if (bytes.len != len) return error.ArtifactIntegrityMismatch;
    try artifacts.validatePayloadSha256WithCancellation(bytes, id[7..71], pages.cancellation);
    // The envelope is a type-domain separator. An arbitrary document body
    // must never alias a routing page and bypass its descendant GC walk.
    if (len < body_header_bytes or !std.mem.eql(u8, bytes[0..8], "AFDBODY1") or
        std.mem.readInt(u64, bytes[8..16], .little) != len - body_header_bytes) return error.InvalidDocumentBody;
    const body_len = len - body_header_bytes;
    std.mem.copyForwards(u8, bytes[0..body_len], bytes[body_header_bytes..]);
    return alloc.realloc(bytes, body_len);
}

/// Validate immutable identity and format without fetching the root body.
/// An overlay-only lookup may skip base I/O, never its declared source checks.
pub fn validateRootSource(source: refs.ArtifactRef) !artifacts.UploadScope {
    if (source.kind != .document_facts or !(((source.metadata_version == Root.packed_metadata_version or source.metadata_version == Root.inline_leaf_metadata_version) and source.byte_len >= Root.packed_header_bytes and source.byte_len <= Root.max_encoded_bytes) or ((source.metadata_version == 3 or source.metadata_version == 4) and source.byte_len == 512) or ((source.metadata_version == 4 or source.metadata_version == 5 or source.metadata_version == 6 or source.metadata_version == 7 or source.metadata_version == 8 or source.metadata_version == 9 or (source.metadata_version == 10 or source.metadata_version == 11 or source.metadata_version == Root.metadata_version)) and source.byte_len == Root.encoded_bytes) or
        ((source.metadata_version == 10 or source.metadata_version == 11 or source.metadata_version == Root.metadata_version) and source.byte_len == Root.encoded_bytes + Root.named_extension_bytes)))
        return error.InvalidDocumentFactsRoot;
    try artifacts.validateSha256ArtifactIdentity(source.artifact_id, source.checksum);
    return (try artifacts.uploadScopeFromArtifactId(source.artifact_id)) orelse return error.InvalidDocumentFactsRoot;
}

pub fn loadRoot(alloc: Allocator, pages: *page_store.PageStore, source: refs.ArtifactRef) !Root {
    const scope = try validateRootSource(source);
    const bytes = if (pages.read_cache) |cache|
        try cache.read(cache.ptr, alloc, pages.artifacts, source, 0, @intCast(source.byte_len), try artifacts.sha256DigestFromChecksum(source.checksum), pages.cancellation, pages.remaining_read_bytes)
    else bytes: {
        try artifacts.chargeReadBudget(pages.remaining_read_bytes, source.byte_len);
        break :bytes try pages.artifacts.getRangeAllocWithCancellationUsingAllocator(alloc, source.artifact_id, 0, @intCast(source.byte_len), pages.cancellation);
    };
    defer alloc.free(bytes);
    try artifacts.validatePayloadSha256WithCancellation(bytes, source.checksum, pages.cancellation);
    const magic = switch (source.metadata_version) {
        3 => "AFDFACT3",
        4 => "AFDFACT4",
        5 => "AFDFACT5",
        6 => "AFDFACT6",
        7 => "AFDFACT7",
        8 => "AFDFACT8",
        9 => "AFDFACT9",
        10 => "AFDFACTA",
        11 => "AFDFACTB",
        12 => "AFDFACTC",
        13 => "AFDFACTD",
        14 => "AFDFACTE",
        else => return error.InvalidDocumentFactsRoot,
    };
    if (!std.mem.eql(u8, bytes[0..8], magic)) return error.InvalidDocumentFactsRoot;
    const root = try Root.decode(bytes);
    if (!std.mem.eql(u8, &root.domain, &scope.domain)) return error.GraphPageDomainMismatch;
    if (!std.mem.allEqual(u8, &pages.domain, 0) and !std.mem.eql(u8, &root.domain, &pages.domain)) return error.GraphPageDomainMismatch;
    pages.domain = root.domain;
    if (pages.pack_cache) |cache| {
        cache.clearDirectory();
        pages.inline_page = null;
        if (root.directory_len != 0) {
            const owner = cache.allocator orelse alloc;
            const directory = try owner.dupe(u8, bytes[root.headerBytes()..]);
            cache.directory = .{ .allocator = owner, .bytes = directory };
            pages.inline_page = .{ .ref = root.page.?, .bytes = directory };
        }
    }
    return root;
}

pub fn publishRoot(alloc: Allocator, pages: *page_store.PageStore, root: Root) !refs.ArtifactRef {
    if (!std.mem.eql(u8, &root.domain, &pages.domain)) return error.GraphPageDomainMismatch;
    var published = root;
    published.directory_len = 0;
    var directory: ?tree.Page = null;
    defer if (directory) |*page| page.deinit(alloc);
    if (root.packed_records) if (root.page) |ref| if ((root.inline_leaf_format or ref.height != 0) and ref.bytes <= 4096) {
        directory = try tree.readPage(alloc, pages.store(), ref);
        published.directory_len = @intCast(directory.?.bytes.len);
    };
    const base_size: usize = if (published.packed_records) Root.packed_header_bytes else Root.encoded_bytes;
    const header_size = published.headerBytes();
    const bytes = try alloc.alloc(u8, header_size + published.directory_len);
    defer alloc.free(bytes);
    if (published.packed_records) @memcpy(bytes[0..base_size], &published.encodePackedHeader()) else @memcpy(bytes[0..base_size], &published.encode());
    if (published.named_format) @memcpy(bytes[base_size..header_size], &published.encodeNamedExtension());
    if (directory) |page| @memcpy(bytes[header_size..], page.bytes);
    _ = try Root.decode(bytes);
    const body = try putEncoded(pages, bytes);
    const id = try body.identity(root.domain);
    const owned_id = try alloc.dupe(u8, &id);
    errdefer alloc.free(owned_id);
    return .{ .kind = .document_facts, .artifact_id = owned_id, .checksum = try alloc.dupe(u8, id[7..71]), .byte_len = bytes.len, .metadata_version = if (root.inline_leaf_format) Root.inline_leaf_metadata_version else if (root.packed_records) Root.packed_metadata_version else if (root.canonical_records) Root.metadata_version else if (root.inline_records) 11 else 10 };
}

pub fn retainRoot(alloc: Allocator, pages: *page_store.PageStore, source: refs.ArtifactRef, retained: *std.StringHashMapUnmanaged(void)) !void {
    if (retained.contains(source.artifact_id)) return;
    const root = try loadRoot(alloc, pages, source);
    var visitor = Reachability{ .alloc = alloc, .pages = pages, .retained = retained };
    if (root.page) |page| try tree.walkPostOrder(alloc, pages.store(), page, &visitor, false);
    for (root.pending_pages ++ [_]?tree.Ref{ root.audit_page, root.named_pending_page }) |maybe_page| if (maybe_page) |page| try tree.walkPostOrder(alloc, pages.store(), page, &visitor, false);
    try visitor.mark(source.artifact_id);
}

pub fn reclaimRoot(alloc: Allocator, pages: *page_store.PageStore, source: refs.ArtifactRef, retained: *const std.StringHashMapUnmanaged(void)) !usize {
    if (retained.contains(source.artifact_id)) return 0;
    const root = loadRoot(alloc, pages, source) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    var visitor = Reachability{ .alloc = alloc, .pages = pages, .retained = @constCast(retained), .reclaim = true };
    if (root.page) |page| try tree.walkPostOrder(alloc, pages.store(), page, &visitor, true);
    for (root.pending_pages ++ [_]?tree.Ref{ root.audit_page, root.named_pending_page }) |maybe_page| if (maybe_page) |page| try tree.walkPostOrder(alloc, pages.store(), page, &visitor, true);
    try visitor.mark(source.artifact_id);
    return visitor.deleted;
}

const Reachability = struct {
    alloc: Allocator,
    pages: *page_store.PageStore,
    retained: *std.StringHashMapUnmanaged(void),
    reclaim: bool = false,
    deleted: usize = 0,

    fn mark(self: *@This(), id: []const u8) !void {
        if (self.retained.contains(id)) return;
        if (self.reclaim) {
            try self.pages.cancellation.check();
            self.pages.artifacts.delete(id) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            self.deleted += 1;
        } else {
            const owned = try self.alloc.dupe(u8, id);
            errdefer self.alloc.free(owned);
            try self.retained.put(self.alloc, owned, {});
        }
    }
    pub fn skip(self: *@This(), ref: tree.Ref) !bool {
        return self.retained.contains(&try page_store.PageStore.identity(self.pages.domain, ref));
    }
    pub fn visitRecord(self: *@This(), _: tree.Ref, _: []const u8, value: []const u8) !void {
        const fact = try Fact.decode(value);
        if (fact.media_audit) |audit| try self.mark(&try audit.identity(self.pages.domain));
        if (fact.canonical_body) return;
        if (!fact.body_has_dependencies) return self.mark(&try fact.body.identity(self.pages.domain));
        // A legacy source snapshot can also be an output ancestor. Marking
        // it before walking that ancestry would mistake a source-only mark
        // for a completed dependency traversal (and skip or delete parents).
        var bases = std.ArrayList(BodyRef).empty;
        defer bases.deinit(self.alloc);
        var current: ?BodyRef = fact.body;
        while (current) |body| {
            const id = try body.identity(self.pages.domain);
            if (self.retained.contains(&id)) break;
            const bytes = readStoredBodyAlloc(self.alloc, self.pages, body) catch |err| switch (err) {
                error.FileNotFound => if (self.reclaim) break else return err,
                else => return err,
            };
            defer self.alloc.free(bytes);
            if (isCheckpointBody(bytes)) {
                var descriptor = try parseCheckpointBody(self.alloc, bytes);
                defer descriptor.deinit();
                try bases.append(self.alloc, descriptor.value.base);
                const patch = try std.json.Stringify.valueAlloc(self.alloc, descriptor.value.patch, .{});
                defer self.alloc.free(patch);
                current = try mediaCheckpointParent(self.alloc, patch);
            } else current = try mediaCheckpointParent(self.alloc, bytes);
            // Body links form a content-addressed DAG; count and byte budgets
            // remain owned by the retention operation, just like tree pages.
            try self.mark(&id);
        }
        for (bases.items) |base| try self.mark(&try base.identity(self.pages.domain));
    }
    pub fn visit(self: *@This(), ref: tree.Ref) !void {
        try self.mark(&try page_store.PageStore.identity(self.pages.domain, ref));
    }
};

test "serverless document facts index named enrichment pending documents in an extension" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    var empty = Root{ .domain = store.domain, .policy_fingerprint = @splat(1) };
    const plain = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 12 }, .last_lsn = 1, .last_timestamp_ns = 10 };
    var named = plain;
    named.named_pending = true;
    // Without the extension, no named-pending fact can be indexed.
    try std.testing.expectError(error.InvalidDocumentFact, planAlloc(a, store, empty, &.{.{ .id = "a", .value = named }}, 1));
    empty.named_format = true;
    var first = try planAlloc(a, store, empty, &.{ .{ .id = "a", .value = named }, .{ .id = "b", .value = plain } }, 1);
    defer first.deinit();
    const root = try first.publish(store, empty);
    try std.testing.expectEqual(@as(u64, 1), root.named_pending_count);
    try std.testing.expectEqual([7]u64{ 0, 0, 0, 0, 0, 0, 0 }, root.counts);
    // Base header plus extension round trips; base bytes are unchanged.
    var bytes: [Root.encoded_bytes + Root.named_extension_bytes]u8 = undefined;
    @memcpy(bytes[0..Root.encoded_bytes], &root.encode());
    @memcpy(bytes[Root.encoded_bytes..], &root.encodeNamedExtension());
    const decoded = try Root.decode(&bytes);
    try std.testing.expect(root.eql(decoded));
    try std.testing.expect(!(try Root.decode(&root.encode())).named_format);
    var cursor = try namedPendingCursor(a, store, root, "");
    defer cursor.deinit();
    try std.testing.expectEqualStrings("a", (try cursor.next()).?.key);
    try std.testing.expect((try cursor.next()) == null);
    // Generating the outputs clears the document from the index.
    var second = try planAlloc(a, store, root, &.{.{ .id = "a", .value = plain }}, 2);
    defer second.deinit();
    const next = try second.publish(store, root);
    try std.testing.expectEqual(@as(u64, 0), next.named_pending_count);
    try std.testing.expectEqual(@as(?tree.Ref, null), next.named_pending_page);
}

test "serverless document facts update only touched paths and maintain exact source-fenced counters" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    const empty = Root{ .domain = store.domain, .policy_fingerprint = @splat(1) };
    const fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 12 }, .last_lsn = 1, .last_timestamp_ns = 10, .present = 5, .pending = 3 };
    var first = try planAlloc(a, store, empty, &.{ .{ .id = "a", .value = fact }, .{ .id = "b", .value = fact } }, 1);
    defer first.deinit();
    const root = try first.publish(store, empty);
    try std.testing.expectEqual(@as(usize, 2), memory.writes);
    try std.testing.expect(!std.meta.eql(root.page, root.pending_pages[0]));
    try std.testing.expectEqual(root.pending_pages[0], root.pending_pages[1]);
    try std.testing.expectEqual(@as(u64, 2), root.document_count);
    try std.testing.expectEqual([7]u64{ 2, 0, 2, 2, 2, 0, 0 }, root.counts);
    try std.testing.expect(root.eql(try Root.decode(&root.encode())));
    var v4 = root.encode();
    @memcpy(v4[0..8], "AFDFACT4");
    try std.testing.expect(root.eql(try Root.decode(&v4)));
    // Released v3 roots keep their five original trees readable. Migration
    // rebuilds the separate v4 audit tree from the immutable document facts.
    var legacy = root.encode()[0..512].*;
    @memcpy(legacy[0..8], "AFDFACT3");
    legacy[8] &= 31;
    @memset(legacy[472..], 0);
    const decoded_legacy = try Root.decode(&legacy);
    try std.testing.expectEqual(root.page, decoded_legacy.page);
    try std.testing.expectEqual(root.pending_pages, decoded_legacy.pending_pages);
    try std.testing.expectEqual(@as(?tree.Ref, null), decoded_legacy.audit_page);
    try std.testing.expectEqual(@as(u64, 2), decoded_legacy.document_count);
    var changed = fact;
    changed.present = 2;
    changed.pending = 12;
    var second = try planAlloc(a, store, root, &.{ .{ .id = "a", .value = changed }, .{ .id = "b", .value = null } }, 2);
    defer second.deinit();
    try std.testing.expectError(error.DocumentFactsSourceChanged, second.publish(store, empty));
    const updated = try second.publish(store, root);
    try std.testing.expectEqual([7]u64{ 0, 1, 0, 0, 0, 1, 1 }, updated.counts);
    try std.testing.expectEqual(@as(u64, 1), updated.document_count);
    try std.testing.expect((try lookup(a, store, updated, "b")) == null);
    try std.testing.expectEqual(@as(u3, 5), (try lookup(a, store, root, "a")).?.present);
    try std.testing.expectEqual(@as(u3, 2), (try lookup(a, store, updated, "a")).?.present);
    for (0..4) |stage| {
        var cursor = try pendingCursor(a, store, updated, stage, "");
        defer cursor.deinit();
        if (stage < 2) {
            try std.testing.expectEqual(null, try cursor.next());
        } else {
            try std.testing.expectEqualStrings("a", (try cursor.next()).?.key);
            try std.testing.expectEqual(null, try cursor.next());
        }
    }
    var invalid = updated.encode();
    // The pending subtree cardinality cannot disagree with its exact counter.
    std.mem.writeInt(u64, invalid[96 + 5 * 8 ..][0..8], 0, .little);
    try std.testing.expectError(error.InvalidDocumentFactsRoot, Root.decode(&invalid));
    invalid = updated.encode();
    invalid[7] = '2';
    try std.testing.expectError(error.InvalidDocumentFactsRoot, Root.decode(&invalid));
    try std.testing.expectError(error.DuplicateDocumentFactReplacement, planAlloc(a, store, root, &.{ .{ .id = "a", .value = fact }, .{ .id = "a", .value = null } }, 2));
}

test "serverless document facts pending indexes skip completed prefixes and refresh unchanged pending bits" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    const empty = Root{ .domain = store.domain, .policy_fingerprint = @splat(1) };
    const count = 4096;
    const ids = try a.alloc([8]u8, count);
    defer a.free(ids);
    const replacements = try a.alloc(Replacement, count);
    defer a.free(replacements);
    const completed = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 12 }, .last_lsn = 1, .last_timestamp_ns = 1 };
    for (ids, replacements, 0..) |*id, *replacement, i| {
        std.mem.writeInt(u64, id, i, .big);
        var fact = completed;
        if (i >= count - 2) fact.pending = 1;
        replacement.* = .{ .id = id, .value = fact };
    }
    var plan = try planAlloc(a, store, empty, replacements, 1);
    defer plan.deinit();
    const root = try plan.publish(store, empty);
    memory.reads = 0;
    var cursor = try pendingCursor(a, store, root, 0, "");
    defer cursor.deinit();
    try std.testing.expectEqualSlices(u8, &ids[count - 2], (try cursor.next()).?.key);
    try std.testing.expect(memory.reads <= root.pending_pages[0].?.height + 1);
    var changed = completed;
    changed.pending = 1;
    changed.last_lsn = 2;
    changed.body.digest = @splat(7);
    var update = try planAlloc(a, store, root, &.{.{ .id = &ids[count - 1], .value = changed }}, 2);
    defer update.deinit();
    const next = try update.publish(store, root);
    memory.reads = 0;
    var resumed = try pendingCursorAtRank(a, store, next, 0, 1);
    defer resumed.deinit();
    const record = (try resumed.next()).?;
    try std.testing.expectEqualSlices(u8, &ids[count - 1], record.key);
    try std.testing.expectEqual(changed, try Fact.decode(record.value));
    try std.testing.expect(memory.reads <= next.pending_pages[0].?.height + 1);
    try std.testing.expectEqual(null, try resumed.next());
}

test "serverless document facts allocation failures preserve source and release plan ownership" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const source = Root{ .domain = memory.store().domain, .policy_fingerprint = @splat(1) };
    const Exercise = struct {
        fn run(alloc: Allocator, store: tree.Store, empty: Root) !void {
            const fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 1 }, .last_lsn = 1, .last_timestamp_ns = 0, .present = 7, .pending = 15 };
            var other = fact;
            other.pending = 1;
            var plan = try planAlloc(alloc, store, empty, &.{ .{ .id = "a", .value = fact }, .{ .id = "b", .value = other } }, 1);
            defer plan.deinit();
            const root = try plan.publish(store, empty);
            var next = try planAlloc(alloc, store, root, &.{ .{ .id = "a", .value = null }, .{ .id = "c", .value = fact } }, 2);
            defer next.deinit();
            const updated = try next.publish(store, root);
            try std.testing.expectEqual(root.counts, updated.counts);
            try std.testing.expect((try lookup(alloc, store, root, "a")) != null);
            try std.testing.expect((try lookup(alloc, store, updated, "a")) == null);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Exercise.run, .{ memory.store(), source });
}

test "serverless document facts pending cursors reject wrong-stage future-source and forged ordering entries" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    var fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 1 }, .last_lsn = 1, .last_timestamp_ns = 0 };
    for (0..4) |case| {
        fact.pending = if (case == 0) 0 else 1;
        fact.last_lsn = if (case == 1) 2 else 1;
        const value = fact.encode();
        const key = try pendingOrderKeyAlloc(a, if (case == 2) 0 else fact.last_lsn, "a");
        defer a.free(key);
        const page = (try tree.apply(a, store, null, &.{.{ .key = if (case == 3) key[0..8] else key, .value = &value }})).?;
        const root = Root{ .domain = store.domain, .policy_fingerprint = @splat(1), .wal_end_lsn = 1, .page = page, .pending_pages = .{ page, null, null, null }, .document_count = 1, .counts = .{ 0, 0, 0, 1, 0, 0, 0 } };
        var cursor = try pendingCursor(a, store, root, 0, "");
        defer cursor.deinit();
        try std.testing.expectError(error.InvalidDocumentFact, cursor.next());
    }
}

test "serverless document facts LSN ordering freezes membership despite middle-key arrivals and replaces old pending keys" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    const empty = Root{ .domain = store.domain, .policy_fingerprint = @splat(1) };
    const old = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 12 }, .last_lsn = 1, .last_timestamp_ns = 1, .pending = 15 };
    var tail = old;
    tail.last_lsn = 2;
    var initial = try planAlloc(a, store, empty, &.{ .{ .id = "a", .value = old }, .{ .id = "z", .value = tail } }, 2);
    defer initial.deinit();
    const source = try initial.publish(store, empty);
    const bound = try pendingOrderKeyAlloc(a, 2, "z");
    defer a.free(bound);
    var middle = old;
    middle.last_lsn = 3;
    var changed = old;
    changed.last_lsn = 4;
    changed.body.digest = @splat(7);
    var update = try planAlloc(a, store, source, &.{ .{ .id = "m", .value = middle }, .{ .id = "a", .value = changed } }, 4);
    defer update.deinit();
    for (update.pending_changes) |changes| try std.testing.expectEqual(@as(usize, 3), changes.len);
    const current = try update.publish(store, source);
    for (0..4) |stage| {
        var cursor = try pendingCursor(a, store, current, stage, "");
        defer cursor.deinit();
        const first = (try cursor.next()).?;
        try std.testing.expectEqualStrings("z", first.key);
        try std.testing.expectEqualSlices(u8, bound, first.order_key);
        const second = (try cursor.next()).?;
        try std.testing.expectEqualStrings("m", second.key);
        try std.testing.expect(std.mem.order(u8, second.order_key, bound) == .gt);
        const third = (try cursor.next()).?;
        try std.testing.expectEqualStrings("a", third.key);
        try std.testing.expectEqual(changed, try Fact.decode(third.value));
        try std.testing.expectEqual(null, try cursor.next());
        var resumed = try pendingCursor(a, store, current, stage, bound);
        defer resumed.deinit();
        try std.testing.expectEqualStrings("z", (try resumed.next()).?.key);
    }
}

test "serverless document facts pending ordering preserves maximum accepted document identifiers" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    const empty = Root{ .domain = store.domain, .policy_fingerprint = @splat(1) };
    const id = try a.alloc(u8, max_document_id_bytes);
    defer a.free(id);
    @memset(id, 'k');
    const fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 12 }, .last_lsn = 1, .last_timestamp_ns = 1, .pending = 1 };
    var initial = try planAlloc(a, store, empty, &.{.{ .id = id, .value = fact }}, 1);
    defer initial.deinit();
    const current = try initial.publish(store, empty);
    var cursor = try pendingCursor(a, store, current, 0, "");
    defer cursor.deinit();
    const record = (try cursor.next()).?;
    try std.testing.expectEqualSlices(u8, id, record.key);
    try std.testing.expectEqual(@as(usize, max_pending_key_bytes), record.order_key.len);
    try std.testing.expectEqual(fact, (try lookup(a, store, current, id)).?);
}

test "model aware media audit cycle keeps new arrivals beyond its captured boundary" {
    const a = std.testing.allocator;
    var memory = tree.testing.MemoryStore{ .alloc = a };
    defer memory.deinit();
    const store = memory.store();
    const empty = Root{ .domain = store.domain, .policy_fingerprint = @splat(1) };
    var fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 12 }, .last_lsn = 1, .last_timestamp_ns = 10, .present = 5, .pending = 0 };
    var initial = try planAlloc(a, store, empty, &.{ .{ .id = "a", .value = fact }, .{ .id = "z", .value = fact } }, 1);
    defer initial.deinit();
    const original = try initial.publish(store, empty);
    var tail = try mediaCursor(a, store, original, "", 1);
    defer tail.deinit();
    const upper = try a.dupe(u8, (try tail.next()).?.order_key);
    defer a.free(upper);
    var first = try mediaCursor(a, store, original, "", null);
    defer first.deinit();
    const after = try a.dupe(u8, (try first.next()).?.order_key);
    defer a.free(after);
    fact.last_lsn = 2;
    var arrivals = try planAlloc(a, store, original, &.{.{ .id = "a0", .value = fact }}, 2);
    defer arrivals.deinit();
    const next_head = try arrivals.publish(store, original);
    var resumed = try mediaCursor(a, store, next_head, after, null);
    defer resumed.deinit();
    var next = (try resumed.next()).?;
    if (std.mem.eql(u8, next.order_key, after)) next = (try resumed.next()).?;
    // A finite cycle captured at WAL 1 must not admit the WAL 2 arrival.
    if (std.mem.order(u8, next.order_key, upper) != .gt) try std.testing.expectEqualStrings("z", next.key);
}

test "model aware media checkpoint bodies retain and reclaim their authenticated ancestry" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}/checkpoint-retention", .{tmp.sub_path});
    var fs = try @import("../artifacts/fs_store.zig").FsStore.init(a, path);
    defer fs.deinit();
    var objects = fs.artifactStore();
    var reads: u64 = 16 * 1024 * 1024;
    var writes: u64 = 16 * 1024 * 1024;
    var pages = page_store.PageStore{ .domain = page_store.PageStore.namespaceDomain("docs"), .attempt = @splat(1), .artifacts = &objects, .remaining_read_bytes = &reads, .remaining_write_bytes = &writes };
    const parent = try putBody(a, &pages, "{\"_enrichment\":{\"chunk_embeddings_checkpoint\":{\"format\":1}}}");
    const child_bytes = try std.json.Stringify.valueAlloc(a, .{ ._enrichment = .{ .chunk_embeddings_checkpoint = .{ .format = 1, .parent = parent } } }, .{});
    defer a.free(child_bytes);
    const child = try putBody(a, &pages, child_bytes);
    const initial = Root{ .domain = pages.domain, .policy_fingerprint = @splat(2) };
    var first = try planAlloc(a, pages.store(), initial, &.{.{ .id = "doc", .value = .{ .body = parent, .body_has_dependencies = true, .last_lsn = 1, .last_timestamp_ns = 1 } }}, 1);
    defer first.deinit();
    const first_root = try first.publish(pages.store(), initial);
    const first_ref = try publishRoot(a, &pages, first_root);
    defer {
        a.free(first_ref.artifact_id);
        a.free(first_ref.checksum);
    }
    var second = try planAlloc(a, pages.store(), first_root, &.{.{ .id = "doc", .value = .{ .body = child, .body_has_dependencies = true, .last_lsn = 2, .last_timestamp_ns = 2 } }}, 2);
    defer second.deinit();
    const second_root = try second.publish(pages.store(), first_root);
    const second_ref = try publishRoot(a, &pages, second_root);
    defer {
        a.free(second_ref.artifact_id);
        a.free(second_ref.checksum);
    }
    var retained: std.StringHashMapUnmanaged(void) = .empty;
    defer {
        var keys = retained.keyIterator();
        while (keys.next()) |key| a.free(key.*);
        retained.deinit(a);
    }
    try retainRoot(a, &pages, second_ref, &retained);
    try std.testing.expect(retained.contains(&try parent.identity(pages.domain)));
    try std.testing.expect(retained.contains(&try child.identity(pages.domain)));
    _ = try reclaimRoot(a, &pages, first_ref, &retained);
    const old_body = try readBodyAlloc(a, &pages, parent);
    defer a.free(old_body);
    var empty: std.StringHashMapUnmanaged(void) = .empty;
    defer empty.deinit(a);
    try std.testing.expect(try reclaimRoot(a, &pages, second_ref, &empty) >= 3);
    try std.testing.expectError(error.FileNotFound, objects.getAlloc(&try parent.identity(pages.domain)));
}

test "model aware media serverless compact checkpoint bodies retain and reclaim shared source and output ancestry" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}/checkpoint-retention", .{tmp.sub_path});
    var fs = try @import("../artifacts/fs_store.zig").FsStore.init(a, path);
    defer fs.deinit();
    var objects = fs.artifactStore();
    var reads: u64 = 16 * 1024 * 1024;
    var writes: u64 = 16 * 1024 * 1024;
    var pages = page_store.PageStore{ .domain = page_store.PageStore.namespaceDomain("docs"), .attempt = @splat(1), .artifacts = &objects, .remaining_read_bytes = &reads, .remaining_write_bytes = &writes };
    const ancestor = try putBody(a, &pages, "{\"source\":\"original input\"}");
    const legacy = try std.json.Stringify.valueAlloc(a, .{ .source = "original input", ._enrichment = .{ .chunk_embeddings_checkpoint = .{ .format = 1, .parent = ancestor } } }, .{});
    defer a.free(legacy);
    const base = try putBody(a, &pages, legacy);
    const first_page = try std.json.Stringify.valueAlloc(a, .{ ._enrichment = .{ .chunk_embeddings_checkpoint = .{ .format = 1, .parent = base } } }, .{});
    defer a.free(first_page);
    const parent_payload = try encodeCheckpointBodyAlloc(a, base, first_page);
    defer a.free(parent_payload);
    const parent = try putBody(a, &pages, parent_payload);
    const child_bytes = try std.json.Stringify.valueAlloc(a, .{ ._enrichment = .{ .chunk_embeddings_checkpoint = .{ .format = 1, .parent = parent } } }, .{});
    defer a.free(child_bytes);
    const child_payload = try encodeCheckpointBodyAlloc(a, base, child_bytes);
    defer a.free(child_payload);
    const child = try putBody(a, &pages, child_payload);
    const initial = Root{ .domain = pages.domain, .policy_fingerprint = @splat(2) };
    var first = try planAlloc(a, pages.store(), initial, &.{.{ .id = "doc", .value = .{ .body = parent, .body_has_dependencies = true, .last_lsn = 1, .last_timestamp_ns = 1 } }}, 1);
    defer first.deinit();
    const first_root = try first.publish(pages.store(), initial);
    const first_ref = try publishRoot(a, &pages, first_root);
    defer {
        a.free(first_ref.artifact_id);
        a.free(first_ref.checksum);
    }
    var second = try planAlloc(a, pages.store(), first_root, &.{.{ .id = "doc", .value = .{ .body = child, .body_has_dependencies = true, .last_lsn = 2, .last_timestamp_ns = 2 } }}, 2);
    defer second.deinit();
    const second_root = try second.publish(pages.store(), first_root);
    const second_ref = try publishRoot(a, &pages, second_root);
    defer {
        a.free(second_ref.artifact_id);
        a.free(second_ref.checksum);
    }
    var retained: std.StringHashMapUnmanaged(void) = .empty;
    defer {
        var keys = retained.keyIterator();
        while (keys.next()) |key| a.free(key.*);
        retained.deinit(a);
    }
    try retainRoot(a, &pages, second_ref, &retained);
    try std.testing.expect(retained.contains(&try ancestor.identity(pages.domain)));
    try std.testing.expect(retained.contains(&try base.identity(pages.domain)));
    try std.testing.expect(retained.contains(&try parent.identity(pages.domain)));
    try std.testing.expect(retained.contains(&try child.identity(pages.domain)));
    _ = try reclaimRoot(a, &pages, first_ref, &retained);
    const old_body = try readBodyAlloc(a, &pages, parent);
    defer a.free(old_body);
    var empty: std.StringHashMapUnmanaged(void) = .empty;
    defer empty.deinit(a);
    try std.testing.expect(try reclaimRoot(a, &pages, second_ref, &empty) >= 3);
    try std.testing.expectError(error.FileNotFound, objects.getAlloc(&try parent.identity(pages.domain)));
    try std.testing.expectError(error.FileNotFound, objects.getAlloc(&try base.identity(pages.domain)));
    try std.testing.expectError(error.FileNotFound, objects.getAlloc(&try ancestor.identity(pages.domain)));
}

test "serverless document facts decode legacy records and fence witness extensions" {
    const fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 128 }, .last_lsn = 1, .last_timestamp_ns = 2 };
    var bytes = fact.encode();
    try std.testing.expectEqualDeep(fact, try Fact.decode(bytes[0..80]));
    var witnessed = fact;
    witnessed.media_audit = .{ .digest = @splat(4), .attempt = @splat(2), .bytes = 512 };
    bytes = witnessed.encode();
    try std.testing.expectEqualDeep(witnessed, try Fact.decode(&bytes));
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(bytes[0..80]));
    bytes[75] = 0;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(&bytes));
    bytes = fact.encode();
    bytes[75] = 2;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(&bytes));
    const root = Root{ .domain = @splat(1), .policy_fingerprint = @splat(2) };
    var encoded = root.encode();
    @memcpy(encoded[0..8], "AFDFACT7");
    try std.testing.expectEqualDeep(root, try Root.decode(&encoded));
}

test "serverless document facts retain admitted source costs and migrate version 8 records" {
    var fact = Fact{ .body = .{ .digest = @splat(3), .attempt = @splat(1), .bytes = 4096 }, .last_lsn = 1, .last_timestamp_ns = 2 };
    var bytes = fact.encode();
    try std.testing.expectEqualDeep(fact, try Fact.decode(bytes[0..136]));
    fact.source_input_bytes = 128;
    bytes = fact.encode();
    try std.testing.expectEqualDeep(fact, try Fact.decode(&bytes));
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(bytes[0..136]));
    bytes[76] = 0;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(&bytes));
    const root = Root{ .domain = @splat(1), .policy_fingerprint = @splat(2) };
    var encoded = root.encode();
    @memcpy(encoded[0..8], "AFDFACT8");
    try std.testing.expectEqualDeep(root, try Root.decode(&encoded));
}

test "serverless document facts v10 packs authenticate ranges and preserve legacy roots" {
    const a = std.testing.allocator;
    var memory = @import("objectstore").MemoryClient.init(a);
    defer memory.deinit();
    var impl = try @import("../artifacts/object_store.zig").ObjectStore.initWithClient(a, memory.client(), "artifacts", "tenant");
    var store = impl.artifactStore();
    defer store.deinit();
    var reads: u64 = 16 * 1024 * 1024;
    var writes: u64 = reads;
    var pages = page_store.PageStore{ .domain = page_store.PageStore.namespaceDomain("packs"), .attempt = @splat(1), .artifacts = &store, .remaining_read_bytes = &reads, .remaining_write_bytes = &writes };
    var output: [2]BodyRef = undefined;
    try putBodyPack(a, &pages, &.{ "{\"text\":\"one\"}", "{\"text\":\"two\"}" }, &output);
    try std.testing.expectEqual(output[0].pack.?.digest, output[1].pack.?.digest);
    const value = try readBodyAlloc(a, &pages, output[1]);
    defer a.free(value);
    try std.testing.expectEqualStrings("{\"text\":\"two\"}", value);
    const first = Fact{ .body = output[0], .last_lsn = 1, .last_timestamp_ns = 1 };
    const encoded = try first.encodeAlloc(a);
    defer a.free(encoded);
    try std.testing.expectEqual(first, try Fact.decode(encoded));
    var bad = output[0];
    bad.pack.?.offset += 1;
    try std.testing.expectError(error.ArtifactIntegrityMismatch, readBodyAlloc(a, &pages, bad));
    const legacy = Root{ .domain = pages.domain, .policy_fingerprint = @splat(1) };
    const legacy_ref = try publishRoot(a, &pages, legacy);
    defer a.free(legacy_ref.artifact_id);
    defer a.free(legacy_ref.checksum);
    var plan = try planAlloc(a, pages.store(), legacy, &.{.{ .id = "a", .value = first }}, 1);
    defer plan.deinit();
    const root = try plan.publish(pages.store(), legacy);
    const ref = try publishRoot(a, &pages, root);
    defer a.free(ref.artifact_id);
    defer a.free(ref.checksum);
    try std.testing.expectEqual(@as(u16, 10), ref.metadata_version);
    var retained = std.StringHashMapUnmanaged(void).empty;
    defer {
        var keys = retained.keyIterator();
        while (keys.next()) |key| a.free(key.*);
        retained.deinit(a);
    }
    try retainRoot(a, &pages, ref, &retained);
    try std.testing.expect(retained.contains(&try output[0].identity(pages.domain)));
}

test "serverless document facts retained v3 root protects shared data during reclamation" {
    const a = std.testing.allocator;
    var memory = @import("objectstore").MemoryClient.init(a);
    defer memory.deinit();
    var impl = try @import("../artifacts/object_store.zig").ObjectStore.initWithClient(a, memory.client(), "artifacts", "tenant");
    var store = impl.artifactStore();
    defer store.deinit();
    var reads: u64 = 16 * 1024 * 1024;
    var writes: u64 = reads;
    var pages = page_store.PageStore{ .domain = page_store.PageStore.namespaceDomain("retention"), .attempt = @splat(1), .artifacts = &store, .remaining_read_bytes = &reads, .remaining_write_bytes = &writes };
    const contents = "{\"text\":\"one\"}";
    const body = try putBody(a, &pages, contents);
    const first: Fact = .{ .body = body, .last_lsn = 1, .last_timestamp_ns = 1 };
    const empty: Root = .{ .domain = pages.domain, .policy_fingerprint = @splat(1) };
    var plan = try planAlloc(a, pages.store(), empty, &.{.{ .id = "a", .value = first }}, 1);
    defer plan.deinit();
    const root = try plan.publish(pages.store(), empty);
    const ref = try publishRoot(a, &pages, root);
    defer a.free(ref.artifact_id);
    defer a.free(ref.checksum);
    try std.testing.expectEqual(@as(u16, 10), ref.metadata_version);
    var retained = std.StringHashMapUnmanaged(void).empty;
    defer {
        var keys = retained.keyIterator();
        while (keys.next()) |key| a.free(key.*);
        retained.deinit(a);
    }
    // A retained manifest can still name the old root when a newer manifest
    // covering the same pages expires. Mark through the old root first.
    var v3_bytes = root.encode()[0..512].*;
    @memcpy(v3_bytes[0..8], "AFDFACT3");
    v3_bytes[8] &= 31;
    @memset(v3_bytes[472..], 0);
    const stored = try putEncoded(&pages, &v3_bytes);
    const id = try stored.identity(pages.domain);
    const v3: refs.ArtifactRef = .{ .kind = .document_facts, .artifact_id = &id, .byte_len = v3_bytes.len, .checksum = id[7..71], .metadata_version = 3 };
    try retainRoot(a, &pages, v3, &retained);
    try std.testing.expect(retained.contains(&id));
    try std.testing.expect(retained.contains(&try body.identity(pages.domain)));
    _ = try reclaimRoot(a, &pages, ref, &retained);
    const surviving = try readBodyAlloc(a, &pages, body);
    defer a.free(surviving);
    try std.testing.expectEqualStrings(contents, surviving);
}

test "serverless merged facts preserve packed bodies media audit provenance and legacy encodings" {
    const a = std.testing.allocator;
    const original = Fact{ .body = .{ .digest = @splat(1), .attempt = @splat(2), .bytes = 32, .pack = .{ .digest = @splat(3), .bytes = 128, .offset = 16 } }, .body_has_dependencies = true, .media_audit = .{ .digest = @splat(4), .attempt = @splat(5), .bytes = 16 }, .source_input_bytes = 1000, .last_lsn = 7, .last_timestamp_ns = 8, .present = 3, .pending = 4 };
    const encoded = try original.encodeAlloc(a);
    defer a.free(encoded);
    try std.testing.expectEqual(@as(usize, 184), encoded.len);
    try std.testing.expectEqual(original, try Fact.decode(encoded));
    encoded[77] = 0;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(encoded));
    encoded[77] = 1;
    var plain = original;
    plain.body.pack = null;
    for ([_]usize{ 144, 136, 80 }) |size| {
        if (size < 144) plain.source_input_bytes = null;
        if (size < 136) plain.media_audit = null;
        const bytes = try plain.encodeAlloc(a);
        defer a.free(bytes);
        try std.testing.expectEqual(size, bytes.len);
        try std.testing.expectEqual(plain, try Fact.decode(bytes));
    }
    var legacy: [120]u8 = @splat(0);
    const fixed = plain.encode();
    @memcpy(legacy[0..80], fixed[0..80]);
    legacy[74] = 1;
    @memcpy(legacy[80..112], &original.body.pack.?.digest);
    std.mem.writeInt(u32, legacy[112..116], 128, .little);
    std.mem.writeInt(u32, legacy[116..120], 16, .little);
    var expected = plain;
    expected.body = original.body;
    expected.body_has_dependencies = false;
    try std.testing.expectEqual(expected, try Fact.decode(&legacy));
    const empty = Root{ .domain = @splat(1), .policy_fingerprint = @splat(2) };
    const current = empty.encode();
    for ([_][]const u8{ "AFDFACT3", "AFDFACT4" }) |magic| {
        var root = current[0..512].*;
        @memcpy(root[0..8], magic);
        try std.testing.expect(empty.eql(try Root.decode(&root)));
    }
}

test "serverless document facts inline bodies encode bounded authenticated payloads without returning borrowed decoder memory" {
    const a = std.testing.allocator;
    const body = "{\"text\":\"inline\"}";
    const fact = Fact{ .body = .{ .digest = bodyDigest(body), .attempt = @splat(1), .bytes = body.len + body_header_bytes }, .inline_payload = body, .last_lsn = 1, .last_timestamp_ns = 2 };
    const bytes = try fact.encodeAlloc(a);
    defer a.free(bytes);
    var legacy = fact;
    legacy.inline_payload = null;
    @memcpy(legacy.body.digest[0..8], inline_magic);
    const legacy_bytes = try legacy.encodeAlloc(a);
    defer a.free(legacy_bytes);
    try std.testing.expectEqual(legacy.body, (try Fact.decode(legacy_bytes)).body);
    const decoded = try Fact.decode(bytes);
    try std.testing.expect(decoded.inline_payload == null);
    try std.testing.expectEqualStrings(body, inlineBody(bytes).?);
    try std.testing.expectEqual(fact.body, decoded.body);
    try std.testing.expectEqualDeep(decoded, try Fact.decode(indexValue(bytes)));
    bytes[bytes.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(bytes));
    bytes[bytes.len - 1] ^= 1;
    std.mem.writeInt(u32, bytes[8..12], 81, .little);
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(bytes));
    var invalid = fact;
    invalid.inline_payload = &(@as([max_inline_body_bytes + 1]u8, @splat('x')));
    try std.testing.expectError(error.InvalidDocumentFact, invalid.encodeAlloc(a));
}

test "serverless canonical document facts reject unauthenticated physical locators and logical primary records" {
    const a = std.testing.allocator;
    const body = "{\"text\":\"canonical\"}";
    const fact = Fact{ .body = .{ .digest = bodyDigest(body), .attempt = @splat(1), .bytes = body_header_bytes + body.len }, .last_lsn = 1, .last_timestamp_ns = 1, .present = 0, .pending = 0, .inline_payload = body, .canonical_body = true };
    const value = try fact.encodeAlloc(a);
    defer a.free(value);
    try std.testing.expect((try Fact.decode(value)).canonical_body);
    try std.testing.expectError(error.InvalidDocumentFact, decodeRecord(.{ .key = "doc", .value = value }));
    const base = std.mem.readInt(u32, value[8..12], .little);
    const marker = try a.alloc(u8, 16 + base);
    defer a.free(marker);
    @memset(marker[0..16], 0);
    @memcpy(marker[0..8], canonical_reference_magic);
    @memcpy(marker[16..], value[16..][0..base]);
    try std.testing.expect((try Fact.decode(marker)).canonical_body);
    try std.testing.expectError(error.InvalidDocumentFact, decodeRecord(.{ .key = "doc", .value = marker }));
    marker[8] = 1;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(marker));
    value[16 + base + body_header_bytes] ^= 1;
    try std.testing.expectError(error.InvalidDocumentFact, Fact.decode(value));
}
