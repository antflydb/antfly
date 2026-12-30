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

//! Strict SQL charset conversion. Never use the document-ingress decoder here:
//! its replacement and WHATWG LATIN1 aliases change PostgreSQL value semantics.
const std = @import("std");
const A = std.mem.Allocator;
const Budget = @import("json_order.zig").Budget;
const Encoding = enum { utf8, latin1, latin2, latin5, latin9, win1250, win1251, win1252, iso_8859_5, koi8r, koi8u, win866, sql_ascii };

// ISO-8859-9 and ISO-8859-15 each reassign a handful of LATIN1 bytes.
// Keep each table sorted by byte and use it in both directions so the
// displaced LATIN1 characters cannot silently alias the replacements.
const Reassignment = struct { byte: u8, point: u21 };
const latin5_changes = [_]Reassignment{
    .{ .byte = 0xd0, .point = 'Ğ' },
    .{ .byte = 0xdd, .point = 'İ' },
    .{ .byte = 0xde, .point = 'Ş' },
    .{ .byte = 0xf0, .point = 'ğ' },
    .{ .byte = 0xfd, .point = 'ı' },
    .{ .byte = 0xfe, .point = 'ş' },
};
const latin9_changes = [_]Reassignment{
    .{ .byte = 0xa4, .point = '€' },
    .{ .byte = 0xa6, .point = 'Š' },
    .{ .byte = 0xa8, .point = 'š' },
    .{ .byte = 0xb4, .point = 'Ž' },
    .{ .byte = 0xb8, .point = 'ž' },
    .{ .byte = 0xbc, .point = 'Œ' },
    .{ .byte = 0xbd, .point = 'œ' },
    .{ .byte = 0xbe, .point = 'Ÿ' },
};

// Build a strict inverse once at compile time. Keep only the Unicode blocks
// used by these code pages. A zero slot denotes an unassigned character.
const SingleBytePage = struct {
    high: [128]u16,
    inverse: [0x900]u8 = @splat(0),

    fn slot(cp: u21) ?usize {
        return switch (cp) {
            0x80...0x2ff => cp,
            0x0400...0x04ff => 0x300 + (cp - 0x0400),
            0x2000...0x23ff => 0x400 + (cp - 0x2000),
            0x2500...0x25ff => 0x800 + (cp - 0x2500),
            else => null,
        };
    }

    fn init(comptime high: [128]u16) SingleBytePage {
        var page: SingleBytePage = .{ .high = high };
        for (high, 0x80..) |cp, byte| {
            if (cp == 0) continue;
            const index = slot(cp) orelse @compileError("unexpected code point in single-byte mapping");
            if (page.inverse[index] != 0) @compileError("ambiguous single-byte mapping");
            page.inverse[index] = @intCast(byte);
        }
        return page;
    }

    fn decode(self: *const SingleBytePage, byte: u8) !u21 {
        if (byte < 0x80) return byte;
        const cp = self.high[byte - 0x80];
        if (cp == 0) return error.SqlCharsetUntranslatableCharacter;
        return cp;
    }

    fn encode(self: *const SingleBytePage, cp: u21) !u8 {
        if (cp < 0x80) return @intCast(cp);
        const byte = self.inverse[slot(cp) orelse return error.SqlCharsetUntranslatableCharacter];
        if (byte == 0) return error.SqlCharsetUntranslatableCharacter;
        return byte;
    }
};

// Strict ISO 8859-2 and Windows-1250 mappings, indexed from 0x80.
// Bytes 0xc0..0xff are identical. Undefined Windows bytes have no mapping.
const central_upper = [_]u16{
    0x0154, 0x00c1, 0x00c2, 0x0102, 0x00c4, 0x0139, 0x0106, 0x00c7,
    0x010c, 0x00c9, 0x0118, 0x00cb, 0x011a, 0x00cd, 0x00ce, 0x010e,
    0x0110, 0x0143, 0x0147, 0x00d3, 0x00d4, 0x0150, 0x00d6, 0x00d7,
    0x0158, 0x016e, 0x00da, 0x0170, 0x00dc, 0x00dd, 0x0162, 0x00df,
    0x0155, 0x00e1, 0x00e2, 0x0103, 0x00e4, 0x013a, 0x0107, 0x00e7,
    0x010d, 0x00e9, 0x0119, 0x00eb, 0x011b, 0x00ed, 0x00ee, 0x010f,
    0x0111, 0x0144, 0x0148, 0x00f3, 0x00f4, 0x0151, 0x00f6, 0x00f7,
    0x0159, 0x016f, 0x00fa, 0x0171, 0x00fc, 0x00fd, 0x0163, 0x02d9,
};
const latin2_page = SingleBytePage.init([_]u16{
    0x0080, 0x0081, 0x0082, 0x0083, 0x0084, 0x0085, 0x0086, 0x0087,
    0x0088, 0x0089, 0x008a, 0x008b, 0x008c, 0x008d, 0x008e, 0x008f,
    0x0090, 0x0091, 0x0092, 0x0093, 0x0094, 0x0095, 0x0096, 0x0097,
    0x0098, 0x0099, 0x009a, 0x009b, 0x009c, 0x009d, 0x009e, 0x009f,
    0x00a0, 0x0104, 0x02d8, 0x0141, 0x00a4, 0x013d, 0x015a, 0x00a7,
    0x00a8, 0x0160, 0x015e, 0x0164, 0x0179, 0x00ad, 0x017d, 0x017b,
    0x00b0, 0x0105, 0x02db, 0x0142, 0x00b4, 0x013e, 0x015b, 0x02c7,
    0x00b8, 0x0161, 0x015f, 0x0165, 0x017a, 0x02dd, 0x017e, 0x017c,
} ++ central_upper);
const win1250_page = SingleBytePage.init([_]u16{
    0x20ac, 0x0000, 0x201a, 0x0000, 0x201e, 0x2026, 0x2020, 0x2021,
    0x0000, 0x2030, 0x0160, 0x2039, 0x015a, 0x0164, 0x017d, 0x0179,
    0x0000, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014,
    0x0000, 0x2122, 0x0161, 0x203a, 0x015b, 0x0165, 0x017e, 0x017a,
    0x00a0, 0x02c7, 0x02d8, 0x0141, 0x00a4, 0x0104, 0x00a6, 0x00a7,
    0x00a8, 0x00a9, 0x015e, 0x00ab, 0x00ac, 0x00ad, 0x00ae, 0x017b,
    0x00b0, 0x00b1, 0x02db, 0x0142, 0x00b4, 0x00b5, 0x00b6, 0x00b7,
    0x00b8, 0x0105, 0x015f, 0x00bb, 0x013d, 0x02dd, 0x013e, 0x017c,
} ++ central_upper);

// The same consecutive А..я block starts at different byte positions
// in ISO 8859-5 and Windows-1251. DOS 866 splits it around box drawing.
fn consecutive(comptime start: u16, comptime count: usize) [count]u16 {
    var points: [count]u16 = undefined;
    for (&points, 0..) |*point, i| point.* = start + @as(u16, @intCast(i));
    return points;
}

const iso_8859_5_page = SingleBytePage.init(consecutive(0x0080, 32) ++ [_]u16{
    0x00a0, 0x0401, 0x0402, 0x0403, 0x0404, 0x0405, 0x0406, 0x0407,
    0x0408, 0x0409, 0x040a, 0x040b, 0x040c, 0x00ad, 0x040e, 0x040f,
} ++ consecutive(0x0410, 64) ++ [_]u16{
    0x2116, 0x0451, 0x0452, 0x0453, 0x0454, 0x0455, 0x0456, 0x0457,
    0x0458, 0x0459, 0x045a, 0x045b, 0x045c, 0x00a7, 0x045e, 0x045f,
});
const win1251_page = SingleBytePage.init([_]u16{
    0x0402, 0x0403, 0x201a, 0x0453, 0x201e, 0x2026, 0x2020, 0x2021,
    0x20ac, 0x2030, 0x0409, 0x2039, 0x040a, 0x040c, 0x040b, 0x040f,
    0x0452, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014,
    0x0000, 0x2122, 0x0459, 0x203a, 0x045a, 0x045c, 0x045b, 0x045f,
    0x00a0, 0x040e, 0x045e, 0x0408, 0x00a4, 0x0490, 0x00a6, 0x00a7,
    0x0401, 0x00a9, 0x0404, 0x00ab, 0x00ac, 0x00ad, 0x00ae, 0x0407,
    0x00b0, 0x00b1, 0x0406, 0x0456, 0x0491, 0x00b5, 0x00b6, 0x00b7,
    0x0451, 0x2116, 0x0454, 0x00bb, 0x0458, 0x0405, 0x0455, 0x0457,
} ++ consecutive(0x0410, 64));
const win866_page = SingleBytePage.init(consecutive(0x0410, 48) ++ [_]u16{
    0x2591, 0x2592, 0x2593, 0x2502, 0x2524, 0x2561, 0x2562, 0x2556,
    0x2555, 0x2563, 0x2551, 0x2557, 0x255d, 0x255c, 0x255b, 0x2510,
    0x2514, 0x2534, 0x252c, 0x251c, 0x2500, 0x253c, 0x255e, 0x255f,
    0x255a, 0x2554, 0x2569, 0x2566, 0x2560, 0x2550, 0x256c, 0x2567,
    0x2568, 0x2564, 0x2565, 0x2559, 0x2558, 0x2552, 0x2553, 0x256b,
    0x256a, 0x2518, 0x250c, 0x2588, 0x2584, 0x258c, 0x2590, 0x2580,
} ++ consecutive(0x0440, 16) ++ [_]u16{
    0x0401, 0x0451, 0x0404, 0x0454, 0x0407, 0x0457, 0x040e, 0x045e,
    0x00b0, 0x2219, 0x00b7, 0x221a, 0x2116, 0x00a4, 0x25a0, 0x00a0,
});

// KOI8-U replaces eight graphic characters in KOI8-R with letters.
const koi8_graphics = [_]u16{
    0x2500, 0x2502, 0x250c, 0x2510, 0x2514, 0x2518, 0x251c, 0x2524,
    0x252c, 0x2534, 0x253c, 0x2580, 0x2584, 0x2588, 0x258c, 0x2590,
    0x2591, 0x2592, 0x2593, 0x2320, 0x25a0, 0x2219, 0x221a, 0x2248,
    0x2264, 0x2265, 0x00a0, 0x2321, 0x00b0, 0x00b2, 0x00b7, 0x00f7,
};
const koi8_letters = [_]u16{
    0x044e, 0x0430, 0x0431, 0x0446, 0x0434, 0x0435, 0x0444, 0x0433,
    0x0445, 0x0438, 0x0439, 0x043a, 0x043b, 0x043c, 0x043d, 0x043e,
    0x043f, 0x044f, 0x0440, 0x0441, 0x0442, 0x0443, 0x0436, 0x0432,
    0x044c, 0x044b, 0x0437, 0x0448, 0x044d, 0x0449, 0x0447, 0x044a,
    0x042e, 0x0410, 0x0411, 0x0426, 0x0414, 0x0415, 0x0424, 0x0413,
    0x0425, 0x0418, 0x0419, 0x041a, 0x041b, 0x041c, 0x041d, 0x041e,
    0x041f, 0x042f, 0x0420, 0x0421, 0x0422, 0x0423, 0x0416, 0x0412,
    0x042c, 0x042b, 0x0417, 0x0428, 0x042d, 0x0429, 0x0427, 0x042a,
};
const koi8r_page = SingleBytePage.init(koi8_graphics ++ [_]u16{
    0x2550, 0x2551, 0x2552, 0x0451, 0x2553, 0x2554, 0x2555, 0x2556,
    0x2557, 0x2558, 0x2559, 0x255a, 0x255b, 0x255c, 0x255d, 0x255e,
    0x255f, 0x2560, 0x2561, 0x0401, 0x2562, 0x2563, 0x2564, 0x2565,
    0x2566, 0x2567, 0x2568, 0x2569, 0x256a, 0x256b, 0x256c, 0x00a9,
} ++ koi8_letters);
const koi8u_page = SingleBytePage.init(koi8_graphics ++ [_]u16{
    0x2550, 0x2551, 0x2552, 0x0451, 0x0454, 0x2554, 0x0456, 0x0457,
    0x2557, 0x2558, 0x2559, 0x255a, 0x255b, 0x0491, 0x255d, 0x255e,
    0x255f, 0x2560, 0x2561, 0x0401, 0x0404, 0x2563, 0x0406, 0x0407,
    0x2566, 0x2567, 0x2568, 0x2569, 0x256a, 0x0490, 0x256c, 0x00a9,
} ++ koi8_letters);

fn singleBytePage(kind: Encoding) ?*const SingleBytePage {
    return switch (kind) {
        .latin2 => &latin2_page,
        .win1250 => &win1250_page,
        .win1251 => &win1251_page,
        .iso_8859_5 => &iso_8859_5_page,
        .win866 => &win866_page,
        .koi8r => &koi8r_page,
        .koi8u => &koi8u_page,
        else => null,
    };
}

const windows = [_]u21{ 0x20ac, 0, 0x201a, 0x0192, 0x201e, 0x2026, 0x2020, 0x2021, 0x02c6, 0x2030, 0x0160, 0x2039, 0x0152, 0, 0x017d, 0, 0, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014, 0x02dc, 0x2122, 0x0161, 0x203a, 0x0153, 0, 0x017e, 0x0178 };
fn encoding(label: []const u8) !Encoding {
    var buffer: [64]u8 = undefined;
    // PostgreSQL's pg_char_to_encoding compares the ASCII letters and
    // digits of a bounded charset name, e.g. "ISO 8859-1" and "ISO88591".
    // Keep this normalization local to text conversion.
    if (label.len >= buffer.len) return error.SqlInvalidParameterValue;
    var len: usize = 0;
    for (label) |byte| {
        if (byte == 0 or !std.ascii.isAscii(byte)) return error.SqlInvalidParameterValue;
        if (!std.ascii.isAlphanumeric(byte)) continue;
        buffer[len] = std.ascii.toUpper(byte);
        len += 1;
    }
    const name = buffer[0..len];
    if (std.mem.eql(u8, name, "UTF8") or std.mem.eql(u8, name, "UNICODE")) return .utf8;
    if (std.mem.eql(u8, name, "LATIN1") or std.mem.eql(u8, name, "ISO88591")) return .latin1;
    if (std.mem.eql(u8, name, "LATIN2") or std.mem.eql(u8, name, "ISO88592")) return .latin2;
    if (std.mem.eql(u8, name, "LATIN5") or std.mem.eql(u8, name, "ISO88599")) return .latin5;
    if (std.mem.eql(u8, name, "LATIN9") or std.mem.eql(u8, name, "ISO885915")) return .latin9;
    if (std.mem.eql(u8, name, "WIN1250") or std.mem.eql(u8, name, "WINDOWS1250")) return .win1250;
    if (std.mem.eql(u8, name, "WIN1251") or std.mem.eql(u8, name, "WINDOWS1251") or std.mem.eql(u8, name, "WIN")) return .win1251;
    if (std.mem.eql(u8, name, "ISO88595")) return .iso_8859_5;
    if (std.mem.eql(u8, name, "WIN866") or std.mem.eql(u8, name, "WINDOWS866") or std.mem.eql(u8, name, "ALT")) return .win866;
    if (std.mem.eql(u8, name, "KOI8R") or std.mem.eql(u8, name, "KOI8")) return .koi8r;
    if (std.mem.eql(u8, name, "KOI8U")) return .koi8u;
    if (std.mem.eql(u8, name, "WIN1252") or std.mem.eql(u8, name, "WINDOWS1252")) return .win1252;
    if (std.mem.eql(u8, name, "SQLASCII")) return .sql_ascii;
    // Recognized PostgreSQL charsets need strict native conversion tables.
    // Keep their activation guarded instead of replacing unmappable bytes.
    for ([_][]const u8{ "EUCJP", "EUCCN", "EUCKR", "EUCTW", "EUCJIS2004", "SJIS", "SHIFTJIS2004", "BIG5", "GBK", "UHC", "GB18030", "JOHAB", "MULEINTERNAL", "WIN874", "WIN1253", "WIN1254", "WIN1255", "WIN1256", "WIN1257", "WIN1258", "LATIN3", "LATIN4", "LATIN6", "LATIN7", "LATIN8", "LATIN10", "ISO88596", "ISO88597", "ISO88598" }) |known| if (std.mem.eql(u8, name, known)) return error.UnsupportedSqlShape;
    return error.SqlInvalidParameterValue;
}
fn decodeLatin(byte: u8, comptime changes: []const Reassignment) u21 {
    if (byte >= changes[0].byte and byte <= changes[changes.len - 1].byte) {
        inline for (changes) |change| if (byte == change.byte) return change.point;
    }
    return byte;
}
fn decodeByte(byte: u8, kind: Encoding) !u21 {
    if (byte == 0) return error.SqlInvalidCharacterEncoding;
    if (singleBytePage(kind)) |page| return page.decode(byte);
    if (kind == .latin5) return decodeLatin(byte, &latin5_changes);
    if (kind == .latin9) return decodeLatin(byte, &latin9_changes);
    if (kind == .win1252 and byte >= 0x80 and byte < 0xa0) {
        const cp = windows[byte - 0x80];
        if (cp == 0) return error.SqlCharsetUntranslatableCharacter;
        return cp;
    }
    return byte;
}
fn encodeLatin(cp: u21, comptime changes: []const Reassignment) !u8 {
    if (cp >= changes[0].byte) {
        inline for (changes) |change| {
            if (cp == change.point) return change.byte;
            if (cp == change.byte) return error.SqlCharsetUntranslatableCharacter;
        }
    }
    if (cp > 255) return error.SqlCharsetUntranslatableCharacter;
    return @intCast(cp);
}
fn encodePoint(cp: u21, kind: Encoding) !u8 {
    if (cp == 0) return error.SqlInvalidCharacterEncoding;
    if (singleBytePage(kind)) |page| return page.encode(cp);
    if (kind == .latin5) return encodeLatin(cp, &latin5_changes);
    if (kind == .latin9) return encodeLatin(cp, &latin9_changes);
    if (kind == .latin1 and cp <= 255) return @intCast(cp);
    if (kind == .win1252) {
        if (cp < 128 or (cp >= 160 and cp <= 255)) return @intCast(cp);
        for (windows, 0..) |value, index| if (value != 0 and value == cp) return @intCast(128 + index);
    }
    return error.SqlCharsetUntranslatableCharacter;
}
fn utf8Point(bytes: []const u8, at: *usize) !u21 {
    const count = std.unicode.utf8ByteSequenceLength(bytes[at.*]) catch return error.SqlInvalidCharacterEncoding;
    if (count > bytes.len - at.*) return error.SqlInvalidCharacterEncoding;
    const cp = std.unicode.utf8Decode(bytes[at.*..][0..count]) catch return error.SqlInvalidCharacterEncoding;
    if (cp == 0) return error.SqlInvalidCharacterEncoding;
    at.* += count;
    return cp;
}
/// UTF-8 conversion is a checked identity. The immutable input owner must
/// outlive the borrowed result, exactly as for a TEXT identity cast.
pub fn borrowUtf8(bytes: []const u8, label: []const u8, limit: usize, work: *Budget) !?[]const u8 {
    try work.consume(label.len);
    const kind = try encoding(label);
    if (kind != .utf8 and kind != .sql_ascii) return null;
    if (bytes.len > limit) return error.SqlProgramLimitExceeded;
    try validateUtf8(bytes, work);
    return bytes;
}

fn validateUtf8(bytes: []const u8, work: *Budget) !void {
    var at: usize = 0;
    while (at < bytes.len) {
        try work.consume(1);
        _ = try utf8Point(bytes, &at);
    }
}

// PostgreSQL's direct LATIN2 <-> WIN1250 map passes through the C1
// positions not reassigned to Central European letters, even where the
// Windows byte is undefined in Unicode. Do not route these through UTF-8.
fn centralByte(byte: u8, source: Encoding, destination: Encoding) !u8 {
    return switch (byte) {
        0x8a, 0x8c...0x8f, 0x9a, 0x9c...0x9f, 0xa0...0xbf => try encodePoint(try decodeByte(byte, source), destination),
        else => byte,
    };
}

// PostgreSQL exposes direct Cyrillic byte maps for these four encodings.
// KOI8-U has a UTF-8 converter only.
fn hasCyrillicMap(kind: Encoding) bool {
    return switch (kind) {
        .iso_8859_5, .koi8r, .win1251, .win866 => true,
        else => false,
    };
}

fn cyrillicByte(byte: u8, source: Encoding, destination: Encoding) !u8 {
    if (byte < 0x80) return byte;
    // The direct maps use Ukrainian letters in some graphic positions.
    // These exceptions must never affect convert_to/from or UTF-8.
    const cp: u21 = switch (source) {
        .koi8r => try koi8u_page.decode(byte),
        .win866 => switch (byte) {
            0xbd => 'Ґ',
            0xf8 => 'І',
            0xf9 => 'і',
            else => try win866_page.decode(byte),
        },
        else => try decodeByte(byte, source),
    };
    switch (cp) {
        'А'...'я', 'Ё', 'ё' => {},
        'Ґ', 'ґ', 'Є', 'є', 'І', 'і', 'Ї', 'ї' => if (source == .iso_8859_5 or destination == .iso_8859_5)
            return error.SqlCharsetUntranslatableCharacter,
        else => return error.SqlCharsetUntranslatableCharacter,
    }
    return switch (destination) {
        .koi8r => try koi8u_page.encode(cp),
        .win866 => switch (cp) {
            'Ґ' => 0xbd,
            'ґ' => 0xad, // Asymmetric in PostgreSQL. WIN866 0xad decodes as н.
            'І' => 0xf8,
            'і' => 0xf9,
            else => try win866_page.encode(cp),
        },
        else => try encodePoint(cp, destination),
    };
}

/// Convert bytea directly. A null slice borrows the entire immutable input.
/// Resolve both names and validate the source before choosing a converter.
/// SQL_ASCII preserves octets but cannot bypass destination UTF-8 checks.
pub fn transcodeAlloc(a: A, bytes: []const u8, source_label: []const u8, destination_label: []const u8, limit: usize, work: *Budget) !?[]u8 {
    try work.consume(source_label.len);
    const source = try encoding(source_label);
    try work.consume(destination_label.len);
    const destination = try encoding(destination_label);
    if (bytes.len == 0) return null;
    const identity = source == destination or source == .sql_ascii or destination == .sql_ascii;
    if (!identity and (source == .utf8 or destination == .utf8)) {
        // Share the normal two-pass converter. Only an unmappable byte can
        // hide a later source error, which PostgreSQL reports first.
        const kind = if (source == .utf8) destination else source;
        return convertUtf8Alloc(a, bytes, kind, destination == .utf8, limit, work) catch |err| {
            if (err == error.SqlCharsetUntranslatableCharacter) try validateSource(bytes, source, work);
            return err;
        };
    }
    try validateSource(bytes, if (source == .sql_ascii) destination else source, work);
    if (identity) {
        if (bytes.len > limit) return error.SqlProgramLimitExceeded;
        return null;
    }
    const central = (source == .latin2 and destination == .win1250) or (source == .win1250 and destination == .latin2);
    if (!central and !(hasCyrillicMap(source) and hasCyrillicMap(destination))) return error.SqlUndefinedFunction;
    if (bytes.len > limit) return error.SqlProgramLimitExceeded;
    const result = try a.alloc(u8, bytes.len);
    errdefer {
        std.crypto.secureZero(u8, result);
        a.free(result);
    }
    for (bytes, result) |byte, *out| {
        try work.consume(1);
        out.* = if (central) try centralByte(byte, source, destination) else try cyrillicByte(byte, source, destination);
    }
    return result;
}

fn validateSource(bytes: []const u8, source: Encoding, work: *Budget) !void {
    if (source == .utf8) {
        try validateUtf8(bytes, work);
    } else {
        // Every nonzero byte is a valid single-byte source unit. Only a
        // requested conversion may reject an unassigned Windows code.
        var at: usize = 0;
        while (at < bytes.len) {
            const chunk = bytes[at..][0..@min(4096, bytes.len - at)];
            try work.consume(chunk.len);
            if (std.mem.indexOfScalar(u8, chunk, 0) != null) return error.SqlInvalidCharacterEncoding;
            at += chunk.len;
        }
    }
}

/// Two bounded passes: validate/count before allocation, then emit directly
/// into the exact output size. BOMs are data and never change the encoding.
pub fn convertAlloc(a: A, bytes: []const u8, label: []const u8, to_utf8: bool, limit: usize, work: *Budget) ![]u8 {
    try work.consume(label.len);
    return convertUtf8Alloc(a, bytes, try encoding(label), to_utf8, limit, work);
}

fn convertUtf8Alloc(a: A, bytes: []const u8, kind: Encoding, to_utf8: bool, limit: usize, work: *Budget) ![]u8 {
    var size: usize = 0;
    var at: usize = 0;
    while (at < bytes.len) {
        try work.consume(1);
        if (kind == .utf8 or kind == .sql_ascii or !to_utf8) {
            const start = at;
            const cp = try utf8Point(bytes, &at);
            size += if (kind == .utf8 or kind == .sql_ascii) at - start else blk: {
                _ = try encodePoint(cp, kind);
                break :blk 1;
            };
        } else {
            size += try std.unicode.utf8CodepointSequenceLength(try decodeByte(bytes[at], kind));
            at += 1;
        }
        if (size > limit) return error.SqlProgramLimitExceeded;
    }
    const result = try a.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, result);
        a.free(result);
    }
    at = 0;
    var out: usize = 0;
    while (at < bytes.len) {
        try work.consume(1);
        if (kind == .utf8 or kind == .sql_ascii) {
            const start = at;
            _ = try utf8Point(bytes, &at);
            @memcpy(result[out..][0 .. at - start], bytes[start..at]);
            out += at - start;
        } else if (to_utf8) {
            var buffer: [4]u8 = undefined;
            const count = try std.unicode.utf8Encode(try decodeByte(bytes[at], kind), &buffer);
            @memcpy(result[out..][0..count], buffer[0..count]);
            out += count;
            at += 1;
        } else {
            result[out] = try encodePoint(try utf8Point(bytes, &at), kind);
            out += 1;
        }
    }
    return result;
}

test "SQL bytea charset names match PostgreSQL ASCII separator rules" {
    try std.testing.expectEqual(Encoding.latin1, try encoding("ISO 8859-1"));
    try std.testing.expectEqual(Encoding.win1252, try encoding("Windows 1252"));
    try std.testing.expectEqual(Encoding.utf8, try encoding("u.t.f 8"));
    try std.testing.expectEqual(Encoding.sql_ascii, try encoding("SQL ASCII"));
    for ([_][]const u8{ "UTF.8x", "UTF\x008", "utf雪8", ".- _" }) |invalid|
        try std.testing.expectError(error.SqlInvalidParameterValue, encoding(invalid));
    var label: [64]u8 = @splat(' ');
    @memcpy(label[0..4], "UTF8");
    try std.testing.expectEqual(Encoding.utf8, try encoding(label[0..63]));
    try std.testing.expectError(error.SqlInvalidParameterValue, encoding(&label));
}

test "SQL bytea charset conversion is strict bounded and preserves BOMs and LATIN1 C1 bytes" {
    const a = std.testing.allocator;
    const cases = .{
        .{ "café", "UTF8", true, "café" },
        .{ "café", "SQL_ASCII", true, "café" },
        .{ "café", "SQL_ASCII", false, "café" },
        .{ "\xef\xbb\xbfhi", "UTF-8", true, "\xef\xbb\xbfhi" },
        .{ "\x80\xe9", "LATIN1", true, "\xc2\x80é" },
        .{ "\x80\xe9", "WIN1252", true, "€é" },
        .{ "€é", "WIN1252", false, "\x80\xe9" },
        .{ "\xc2\x80é", "LATIN1", false, "\x80\xe9" },
    };
    inline for (cases) |entry| {
        var work: Budget = .{};
        const converted = try convertAlloc(a, entry[0], entry[1], entry[2], 64, &work);
        defer a.free(converted);
        try std.testing.expectEqualSlices(u8, entry[3], converted);
    }
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var work: Budget = .{};
    for ([_][]const u8{ "UTF8", "SQL_ASCII" }) |charset| for ([_][]const u8{ "\xff", "\xc0\x80", "\xed\xa0\x80", "\x00" }) |invalid|
        try std.testing.expectError(error.SqlInvalidCharacterEncoding, convertAlloc(none.allocator(), invalid, charset, true, 32, &work));
    try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), "😀", "LATIN1", false, 32, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, convertAlloc(none.allocator(), "é", "UTF8", true, 1, &work));
    try std.testing.expectError(error.SqlInvalidParameterValue, convertAlloc(none.allocator(), "", "bad", true, 32, &work));
}

test "pgcrypto SQL bytea LATIN2 and WIN1250 preserve distinct Central European mappings" {
    const a = std.testing.allocator;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var work: Budget = .{};
    const Case = struct { name: []const u8, alias: []const u8, bytes: []const u8, text: []const u8 };
    for ([_]Case{
        .{ .name = "LATIN2", .alias = "ISO 8859-2", .bytes = "\x80\xa1\xa9\xac\xb1\xb9\xbc\xd5\xfb\xff", .text = "\xc2\x80ĄŠŹąšźŐű˙" },
        .{ .name = "WIN1250", .alias = "Windows 1250", .bytes = "\x80\xa5\x8a\x8f\xb9\x9a\x9f\xd5\xfb\xff", .text = "€ĄŠŹąšźŐű˙" },
    }) |case| {
        const text = try convertAlloc(a, case.bytes, case.alias, true, case.text.len, &work);
        defer a.free(text);
        try std.testing.expectEqualStrings(case.text, text);
        const bytes = try convertAlloc(a, text, case.name, false, case.bytes.len, &work);
        defer a.free(bytes);
        try std.testing.expectEqualSlices(u8, case.bytes, bytes);

        const kind = try encoding(case.name);
        for (1..256) |i| {
            const byte: u8 = @intCast(i);
            if (kind == .win1250 and std.mem.indexOfScalar(u8, "\x81\x83\x88\x90\x98", byte) != null) {
                try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, decodeByte(byte, kind));
            } else {
                try std.testing.expectEqual(byte, try encodePoint(try decodeByte(byte, kind), kind));
            }
        }
        try std.testing.expectError(error.SqlInvalidCharacterEncoding, convertAlloc(none.allocator(), "\x00", case.name, true, 1, &work));
        try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), "¡", case.name, false, 1, &work));
        try std.testing.expectError(error.SqlProgramLimitExceeded, convertAlloc(none.allocator(), case.bytes, case.name, true, case.text.len - 1, &work));
        try std.testing.expectError(error.SqlProgramLimitExceeded, convertAlloc(none.allocator(), case.text, case.name, false, case.bytes.len - 1, &work));
    }
    try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), "€", "LATIN2", false, 1, &work));
    try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), "\xc2\x80", "WIN1250", false, 1, &work));
}

test "pgcrypto SQL bytea LATIN5 preserves Turkish dotted and dotless I" {
    const a = std.testing.allocator;
    var work: Budget = .{};
    const octets = "\x80Ii\xd0\xdd\xde\xf0\xfd\xfe\xff";
    const text = "\xc2\x80IiĞİŞğışÿ";
    const decoded = try convertAlloc(a, octets, "ISO 8859-9", true, text.len, &work);
    defer a.free(decoded);
    try std.testing.expectEqualStrings(text, decoded);
    const encoded = try convertAlloc(a, text, "Latin-5", false, octets.len, &work);
    defer a.free(encoded);
    try std.testing.expectEqualSlices(u8, octets, encoded);

    var none = std.heap.FixedBufferAllocator.init(&.{});
    for ([_][]const u8{ "Ð", "Ý", "Þ", "ð", "ý", "þ", "€" }) |invalid|
        try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), invalid, "LATIN5", false, 1, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, convertAlloc(none.allocator(), "\x00", "LATIN5", true, 1, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, convertAlloc(none.allocator(), "\xdd", "LATIN5", true, 1, &work));
}

test "pgcrypto SQL bytea LATIN9 round trips and rejects displaced LATIN1 characters" {
    const a = std.testing.allocator;
    var work: Budget = .{};
    const octets = "\x80\xa4\xa6\xa8\xb4\xb8\xbc\xbd\xbe\xe9";
    const text = "\xc2\x80€ŠšŽžŒœŸé";
    const decoded = try convertAlloc(a, octets, "ISO 8859-15", true, text.len, &work);
    defer a.free(decoded);
    try std.testing.expectEqualStrings(text, decoded);
    const encoded = try convertAlloc(a, text, "Latin-9", false, octets.len, &work);
    defer a.free(encoded);
    try std.testing.expectEqualSlices(u8, octets, encoded);

    var none = std.heap.FixedBufferAllocator.init(&.{});
    for ([_][]const u8{ "¤", "¦", "¨", "´", "¸", "¼", "½", "¾" }) |displaced|
        try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), displaced, "LATIN9", false, 1, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, convertAlloc(none.allocator(), "\x00", "LATIN9", true, 1, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, convertAlloc(none.allocator(), "\xa4", "LATIN9", true, 2, &work));
}

test "pgcrypto SQL bytea convert matches PostgreSQL direct Central European maps" {
    // PostgreSQL 18.7, all differing byte positions in both directions.
    const c1 = "\x80\x81\x82\x83\x84\x85\x86\x87\x88\x89\x8b\x90\x91\x92\x93\x94\x95\x96\x97\x98\x99\x9b";
    const latin2 = "AZ" ++ c1 ++ "\xa0\xa1\xa2\xa3\xa4\xa5\xa6\xa7\xa8\xa9\xaa\xab\xac\xad\xae\xaf" ++
        "\xb0\xb1\xb2\xb3\xb4\xb5\xb6\xb7\xb8\xb9\xba\xbb\xbc\xbd\xbe\xbf\xc0\xff";
    const win1250 = "AZ" ++ c1 ++ "\xa0\xa5\xa2\xa3\xa4\xbc\x8c\xa7\xa8\x8a\xaa\x8d\x8f\xad\x8e\xaf" ++
        "\xb0\xb9\xb2\xb3\xb4\xbe\x9c\xa1\xb8\x9a\xba\x9d\x9f\xbd\x9e\xbf\xc0\xff";
    const a = std.testing.allocator;
    var work: Budget = .{};
    inline for (.{
        .{ "ISO 8859-2", "Windows 1250", latin2, win1250, "\x8a\x8c\x8d\x8e\x8f\x9a\x9c\x9d\x9e\x9f" },
        .{ "WIN1250", "LATIN2", win1250, latin2, "\xa6\xa9\xab\xac\xae\xb1\xb5\xb6\xb7\xbb" },
    }) |case| {
        const mapped = (try transcodeAlloc(a, case[2], case[0], case[1], case[3].len, &work)).?;
        defer a.free(mapped);
        try std.testing.expectEqualSlices(u8, case[3], mapped);
        for (case[4]) |bad| {
            try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, transcodeAlloc(a, &.{ 'x', bad }, case[0], case[1], 2, &work));
        }
    }
    // Stop partway through filling the result after source validation.
    var limited: Budget = .{ .remaining = "LATIN2".len + "WIN1250".len + latin2.len + 2 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, transcodeAlloc(a, latin2, "LATIN2", "WIN1250", latin2.len, &limited));
}

test "pgcrypto SQL bytea Cyrillic mappings match PostgreSQL and reject invalid source bytes" {
    const a = std.testing.allocator;
    var work: Budget = .{};
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const sample = "Ёё Ая";
    const Case = struct { kind: Encoding, alias: []const u8, bytes: []const u8 };
    const cases = [_]Case{
        .{ .kind = .iso_8859_5, .alias = "ISO 8859-5", .bytes = "\xa1\xf1 \xb0\xef" },
        .{ .kind = .win1251, .alias = "WIN", .bytes = "\xa8\xb8 \xc0\xff" },
        .{ .kind = .win866, .alias = "ALT", .bytes = "\xf0\xf1 \x80\xef" },
        .{ .kind = .koi8r, .alias = "KOI8", .bytes = "\xb3\xa3 \xe1\xd1" },
        .{ .kind = .koi8u, .alias = "KOI8-U", .bytes = "\xb3\xa3 \xe1\xd1" },
    };
    for (cases) |src| {
        try std.testing.expectEqual(src.kind, try encoding(src.alias));
        const text = try convertAlloc(a, src.bytes, src.alias, true, sample.len, &work);
        defer a.free(text);
        try std.testing.expectEqualStrings(sample, text);
        const encoded = try convertAlloc(a, text, @tagName(src.kind), false, src.bytes.len, &work);
        defer a.free(encoded);
        try std.testing.expectEqualSlices(u8, src.bytes, encoded);
        for (1..256) |i| {
            const byte: u8 = @intCast(i);
            if (src.kind == .win1251 and byte == 0x98) {
                try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, decodeByte(byte, src.kind));
            } else {
                try std.testing.expectEqual(byte, try encodePoint(try decodeByte(byte, src.kind), src.kind));
            }
        }
        try std.testing.expectError(error.SqlProgramLimitExceeded, convertAlloc(none.allocator(), src.bytes, src.alias, true, sample.len - 1, &work));
        try std.testing.expectError(error.SqlInvalidCharacterEncoding, convertAlloc(none.allocator(), "\x00", src.alias, true, 1, &work));
        try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, convertAlloc(none.allocator(), "雪", src.alias, false, 1, &work));
        for (cases) |dst| {
            if (src.kind == dst.kind) continue;
            if (src.kind == .koi8u or dst.kind == .koi8u) {
                try std.testing.expectError(error.SqlUndefinedFunction, transcodeAlloc(none.allocator(), src.bytes, src.alias, dst.alias, 5, &work));
                continue;
            }
            const direct = (try transcodeAlloc(a, src.bytes, src.alias, dst.alias, dst.bytes.len, &work)).?;
            defer a.free(direct);
            try std.testing.expectEqualSlices(u8, dst.bytes, direct);
        }
    }
    try std.testing.expectEqual(Encoding.win1251, try encoding("Windows-1251"));
    try std.testing.expectEqual(Encoding.win866, try encoding("Windows-866"));
    try std.testing.expectError(error.SqlInvalidParameterValue, encoding("CP1251"));
    try std.testing.expectError(error.SqlInvalidParameterValue, encoding("CP866"));
}

test "pgcrypto SQL bytea direct Cyrillic maps preserve PostgreSQL asymmetric byte assignments" {
    const a = std.testing.allocator;
    var work: Budget = .{};
    const win = "\xa5\xb4\xaa\xba\xb2\xb3\xaf\xbf";
    const koi = "\xbd\xad\xb4\xa4\xb6\xa6\xb7\xa7";
    const dos = "\xbd\xad\xf2\xf3\xf8\xf9\xf4\xf5";
    inline for (.{
        .{ "WIN1251", "KOI8R", win, koi },
        .{ "KOI8R", "WIN1251", koi, win },
        .{ "WIN1251", "WIN866", win, dos },
        .{ "WIN866", "WIN1251", dos, "\xa5\xed\xaa\xba\xb2\xb3\xaf\xbf" },
        .{ "KOI8R", "WIN866", koi, dos },
        .{ "WIN866", "KOI8R", dos, "\xbd\xce\xb4\xa4\xb6\xa6\xb7\xa7" },
        .{ "KOI8R", "UTF8", koi, "╫╜╢╓╤╕╥╖" },
        .{ "KOI8U", "UTF8", koi, "ҐґЄєІіЇї" },
        .{ "WIN866", "UTF8", dos, "╜нЄє°∙Її" },
    }) |case| {
        const mapped = (try transcodeAlloc(a, case[2], case[0], case[1], case[3].len, &work)).?;
        defer a.free(mapped);
        try std.testing.expectEqualSlices(u8, case[3], mapped);
    }
    // Both pages encode Є in Unicode, but lack a direct mapping for it.
    try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, transcodeAlloc(a, "a\xa4", "ISO_8859_5", "WIN1251", 2, &work));
    try std.testing.expectError(error.SqlCharsetUntranslatableCharacter, transcodeAlloc(a, "a\xaa", "WIN1251", "ISO_8859_5", 2, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, transcodeAlloc(a, "\x98\x00", "WIN1251", "KOI8R", 2, &work));
    try std.testing.expect(try transcodeAlloc(a, "\x98", "WIN1251", "WIN", 1, &work) == null);
    var limited: Budget = .{ .remaining = "WIN1251".len + "KOI8R".len + win.len + 2 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, transcodeAlloc(a, win, "WIN1251", "KOI8R", win.len, &limited));
}

test "pgcrypto SQL bytea convert validates both encodings and source before dispatch" {
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const a = none.allocator();
    var work: Budget = .{};
    inline for (.{
        .{ "", "LATIN1", "WIN1252" },
        .{ "\x81", "WIN1250", "Windows-1250" },
        .{ "\xff", "SQL_ASCII", "WIN1250" },
        .{ "\x81", "WIN1250", "SQL_ASCII" },
        .{ "é", "SQL_ASCII", "UTF8" },
        .{ "é", "UTF8", "SQL_ASCII" },
    }) |case| try std.testing.expect(try transcodeAlloc(a, case[0], case[1], case[2], case[0].len, &work) == null);
    try std.testing.expectError(error.SqlInvalidParameterValue, transcodeAlloc(a, "\xff", "UTF8", "bad", 2, &work));
    try std.testing.expectError(error.SqlInvalidParameterValue, transcodeAlloc(a, "", "bad", "UTF8", 2, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, transcodeAlloc(a, "\x00", "LATIN1", "WIN1252", 2, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, transcodeAlloc(a, "\xff", "SQL_ASCII", "UTF8", 2, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, transcodeAlloc(a, "\xff", "UTF8", "SQL_ASCII", 2, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, transcodeAlloc(a, "€\xff", "UTF8", "LATIN1", 8, &work));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, transcodeAlloc(a, "\x81\x00", "WIN1250", "UTF8", 8, &work));
    try std.testing.expectError(error.SqlUndefinedFunction, transcodeAlloc(a, "a", "LATIN1", "WIN1252", 1, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, transcodeAlloc(a, "a", "LATIN1", "LATIN1", 0, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, transcodeAlloc(a, "a", "LATIN2", "WIN1250", 0, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, transcodeAlloc(a, "\x80", "WIN1252", "UTF8", 2, &work));
}

test "SQL bytea charset conversion polls shared cancellation and unwinds allocation failures" {
    const a = std.testing.allocator;
    const Faults = struct {
        fn run(alloc: A) !void {
            var work: Budget = .{};
            const text = try convertAlloc(alloc, "\x80\xe9", "WIN1252", true, 64, &work);
            defer alloc.free(text);
            try std.testing.expectEqualStrings("€é", text);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Faults.run, .{});
    const Control = struct {
        calls: usize = 0,
        fail_at: usize,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == self.fail_at) return error.Canceled;
        }
    };
    const bytes: [1024]u8 = @splat(0xe9);
    {
        // Cancel while writing the direct mapping after the source scan.
        var control: Control = .{ .fail_at = 2 };
        var shared: @import("numeric/value.zig").Context = .{ .alloc = a, .checkpoint = Control.check, .ptr = &control, .since_poll = 0 };
        var work: Budget = .{ .shared = &shared };
        try std.testing.expectError(error.Canceled, transcodeAlloc(a, &bytes, "LATIN2", "WIN1250", bytes.len, &work));
        try std.testing.expectError(error.Canceled, work.consume(0));
    }
    for (1..8) |cut| {
        var control: Control = .{ .fail_at = cut };
        var shared: @import("numeric/value.zig").Context = .{ .alloc = a, .checkpoint = Control.check, .ptr = &control };
        var work: Budget = .{ .shared = &shared };
        try std.testing.expectError(error.Canceled, convertAlloc(a, &bytes, "LATIN1", true, 4096, &work));
        try std.testing.expectError(error.Canceled, work.consume(0));
    }
}
