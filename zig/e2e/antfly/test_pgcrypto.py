# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Qualify Antfly's supported pgcrypto overloads against a private PostgreSQL instance."""

import os
import random
import secrets
import shutil
import subprocess
import tempfile
from pathlib import Path

import conftest as harness
import pytest
from recovery_files import assert_no_cleartext


def cyrillic_direct_inputs():
    # PostgreSQL 18 direct converters share 66 letters and all nonzero
    # ASCII bytes. The extra accepted source octets depend on both pages.
    pages = {
        "ISO_8859_5": ("iso8859-5", b""),
        "WIN1251": ("cp1251", bytes.fromhex("a5 b4 aa ba b2 b3 af bf")),
        "KOI8R": ("koi8-r", bytes.fromhex("bd ad b4 a4 b6 a6 b7 a7")),
        "WIN866": ("cp866", bytes.fromhex("bd f2 f3 f4 f5 f8 f9")),
    }
    letters = "Ёё" + "".join(chr(i) for i in range(0x0410, 0x0450))
    for source, (codec, extra) in pages.items():
        common = bytes(range(1, 128)) + letters.encode(codec)
        for destination in pages:
            if source != destination:
                payload = common if destination == "ISO_8859_5" else common + extra
                yield payload, source, destination


def assert_byte_codec_interoperability(antfly, reference, psycopg, password):
    encode = "SELECT encode(%s::bytea, %s::text)"
    decode = "SELECT decode(%s::text, %s::text)"
    # Base64 wraps at 76 characters only after complete three-byte groups.
    for fmt in ("HeX", "BASE64", "escape"):
        for size in (0, 1, 2, 55, 56, 57, 58, 114, 256):
            payload = bytes(range(size))
            expected = reference.execute(encode, (payload, fmt)).fetchone()[0]
            assert antfly.execute(encode, (payload, fmt), prepare=True).fetchone() == (
                expected,
            )
            assert antfly.execute(
                decode, (expected, fmt), prepare=True, binary=True
            ).fetchone() == (payload,)

    # The same byte 0x80 denotes a C1 control in LATIN1 and a euro
    # sign in WIN1252. Hash the converted bytes, including in binary mode.
    convert = (
        "SELECT convert_to(%s::text, %s), convert_from(%s::bytea, %s), "
        "digest(convert_to(%s::text, %s), 'sha256'), "
        "hmac(convert_to(%s::text, %s), decode('00ff', 'hex'), 'sha256')"
    )
    transcode = (
        "SELECT convert(%s::bytea, %s, 'UTF8'), "
        "pg_catalog.convert(%s::bytea, 'UTF8', %s)"
    )
    win1250 = bytes(i for i in range(1, 256) if i not in (0x81, 0x83, 0x88, 0x90, 0x98))
    win1251 = bytes(i for i in range(1, 256) if i != 0x98)
    nonzero = bytes(range(1, 256))
    for label, text, payload in (
        ("ISO 8859-1", "\u0080é", b"\x80\xe9"),
        ("ISO 8859-2", "\u0080ĄŠŹ", b"\x80\xa1\xa9\xac"),
        ("LATIN2", bytes(range(1, 256)).decode("iso8859-2"), bytes(range(1, 256))),
        ("ISO 8859-9", "IiĞİŞğış", b"Ii\xd0\xdd\xde\xf0\xfd\xfe"),
        ("LATIN5", bytes(range(1, 256)).decode("iso8859-9"), bytes(range(1, 256))),
        ("ISO 8859-15", "\u0080€é", b"\x80\xa4\xe9"),
        ("LATIN9", bytes(range(1, 256)).decode("iso8859-15"), bytes(range(1, 256))),
        ("Windows 1250", "€ĄŠŹ", b"\x80\xa5\x8a\x8f"),
        ("WIN1250", win1250.decode("cp1250"), win1250),
        ("ISO_8859_5", nonzero.decode("iso8859-5"), nonzero),
        ("WIN1251", win1251.decode("cp1251"), win1251),
        ("WIN866", nonzero.decode("cp866"), nonzero),
        ("KOI8R", nonzero.decode("koi8-r"), nonzero),
        ("KOI8U", nonzero.decode("koi8-u"), nonzero),
        ("Windows 1252", "€é", b"\x80\xe9"),
        ("u.t.f 8", "雪", "雪".encode()),
        ("SQL ASCII", "é", "é".encode()),
        ("unknown", None, None),
    ):
        args = (text, label, payload, label, text, label, text, label)
        expected = reference.execute(convert, args).fetchone()
        assert expected[:2] == (payload, text)
        for binary in (True, False):
            cursor = antfly.execute(convert, args, prepare=True, binary=binary)
            oids = [column.type_code for column in cursor.description]
            assert oids == [17, 25, 17, 17]
            assert cursor.fetchone() == expected

        utf8 = text.encode() if text is not None else None
        args = (payload, label, utf8, label)
        expected = reference.execute(transcode, args).fetchone()
        assert expected == (utf8, payload)
        for binary in (True, False):
            cursor = antfly.execute(transcode, args, prepare=True, binary=binary)
            assert [column.type_code for column in cursor.description] == [17, 17]
            assert cursor.fetchone() == expected

    # The direct maps can differ from a UTF8 round trip, even
    # for some unassigned Windows bytes. Check every accepted source octet.
    direct = "SELECT convert(%s::bytea, %s::text, %s::text)"
    latin_gaps = bytes.fromhex("8a 8c 8d 8e 8f 9a 9c 9d 9e 9f")
    win_gaps = bytes.fromhex("a6 a9 ab ac ae b1 b5 b6 b7 bb")
    for args in (
        (bytes(i for i in range(1, 256) if i not in latin_gaps), "LATIN2", "WIN1250"),
        (bytes(i for i in range(1, 256) if i not in win_gaps), "WIN1250", "LATIN2"),
        *cyrillic_direct_inputs(),
        (b"\x98", "WIN1251", "WIN"),
        (b"", "KOI8U", "KOI8R"),
        (b"\x81", "WIN1250", "WIN1250"),
        (b"\xff", "SQL_ASCII", "LATIN1"),
        (b"\x81", "WIN1250", "SQL_ASCII"),
        (b"", "LATIN1", "WIN1252"),
        (b"\x00", None, "UTF8"),
        (b"\x00", "UTF8", None),
    ):
        expected = reference.execute(direct, args).fetchone()
        for binary in (True, False):
            cursor = antfly.execute(direct, args, prepare=True, binary=binary)
            assert cursor.description[0].type_code == 17
            assert cursor.fetchone() == expected

    # Keep non-UTF8 data binary through encryption and decode on the peer.
    encrypt = (
        "SELECT pgp_sym_encrypt_bytea(convert_to(%s::text, %s), %s, "
        "'cipher-algo=aes256,s2k-digest-algo=sha256')"
    )
    decrypt = "SELECT convert_from(pgp_sym_decrypt_bytea(%s::bytea, %s), %s)"
    for label, alias, sample in (
        ("LATIN5", "ISO 8859-9", "Iğdır, İstanbul, Şişli"),
        ("LATIN2", "ISO 8859-2", "Zażółć gęślą jaźń"),
        ("WIN1250", "Windows 1250", "Łódź, Český Krumlov, 10 €"),
        ("WIN1251", "Windows 1251", "Ґрунт і Європа, 10 €"),
        ("KOI8U", "KOI8-U", "Україна, Київ, ґанок"),
        ("KOI8R", "KOI8", "Ёж, ╓╕╖"),
        ("WIN866", "ALT", "Ёж, № 10"),
        ("ISO_8859_5", "ISO 8859-5", "Београд, Љубљана"),
    ):
        for sender, receiver in ((reference, antfly), (antfly, reference)):
            packet = sender.execute(
                encrypt, (sample, label, password), prepare=True
            ).fetchone()[0]
            recovered = receiver.execute(
                decrypt, (packet, password, alias), prepare=True
            )
            assert recovered.fetchone() == (sample,)

    # Binary substring must preserve arbitrary octets, not the bytea display
    # encoding. Start and length are int4 even for a bound NULL.
    statement = "SELECT substring(%s::bytea FROM %s::int FOR %s::int)"
    raw = b"\x00\xff\xc3\xa9\x80"
    for args in (
        (raw, 2, 2),
        (raw, 0, 2),
        (raw, -3, 3),
        (raw, 3, 0),
        (raw, 2, 2147483647),
        (raw, 2147483647, 1),
        (raw, 1, None),
        (raw, None, 1),
        (None, 1, -1),
    ):
        expected = reference.execute(statement, args).fetchone()
        for binary in (True, False):
            assert (
                antfly.execute(statement, args, prepare=True, binary=binary).fetchone()
                == expected
            )

    read_byte = "SELECT get_byte(%s::bytea, %s::int)"
    write_byte = "SELECT set_byte(%s::bytea, %s::int, %s::int)"
    for query, args in (
        (read_byte, (raw, 1)),
        (read_byte, (raw, None)),
        (read_byte, (None, -1)),
        (write_byte, (raw, 0, -3)),
        (write_byte, (raw, 1, 256)),
        (write_byte, (raw, 4, 1023)),
        (write_byte, (raw, 222, None)),
        (write_byte, (raw, None, 1)),
        (write_byte, (None, -1, 0)),
    ):
        expected = reference.execute(query, args).fetchone()
        for binary in (True, False):
            cursor = antfly.execute(query, args, prepare=True, binary=binary)
            assert cursor.description[0].type_code == (23 if query == read_byte else 17)
            assert cursor.fetchone() == expected

    read_bit = "SELECT get_bit(%s::bytea, %s::bigint)"
    write_bit = "SELECT set_bit(%s::bytea, %s::bigint, %s::int)"
    count_bits = "SELECT bit_count(%s::bytea)"
    for query, args, oid in (
        (read_bit, (raw, 0), 23),
        (read_bit, (raw, 7), 23),
        (read_bit, (raw, 8), 23),
        (read_bit, (raw, 39), 23),
        (read_bit, (raw, None), 23),
        (read_bit, (None, -1), 23),
        (write_bit, (raw, 7, 1), 17),
        (write_bit, (raw, 8, 0), 17),
        (write_bit, (raw, 39, 0), 17),
        (write_bit, (raw, -1, None), 17),
        (write_bit, (raw, None, 2), 17),
        (write_bit, (None, -1, 2), 17),
        (count_bits, (None,), 20),
        (count_bits, (b"",), 20),
        (count_bits, (raw,), 20),
        (count_bits, (bytes(range(256)) * 16 + raw,), 20),
    ):
        expected = reference.execute(query, args).fetchone()
        for binary in (True, False):
            cursor = antfly.execute(query, args, prepare=True, binary=binary)
            assert cursor.description[0].type_code == oid
            assert cursor.fetchone() == expected

    for value, fmt in (
        (" 0F\t12\r\nab ", "hex"),
        ("Y Q\t=\r=\n", "base64"),
        ("+/8=", "base64"),
        # PostgreSQL accepts nonzero pad bits and retains the first padding
        # count when consuming subsequent quartets.
        ("YWJ=", "base64"),
        ("YQ=a", "base64"),
        ("YQ==YWJj", "base64"),
        (r"雪\000\377\\\1234", "ESCAPE"),
    ):
        args = (value, fmt)
        assert (
            antfly.execute(decode, args, prepare=True).fetchone()
            == reference.execute(decode, args).fetchone()
        )

    for query in (
        "SELECT encode(digest(decode('00ff', 'hex'), 'sha256'), 'hex')",
        "SELECT encode(substr(decode('00ff80', 'hex'), 2), 'hex')",
        "SELECT get_byte(digest('abc', 'sha256'), 0)",
        "SELECT pg_catalog.get_bit(pg_catalog.set_bit('a'::bytea, 7, 1), 7)",
        "SELECT pg_catalog.bit_count(digest('abc', 'sha256'))",
        "SELECT pg_catalog.get_byte(pg_catalog.set_byte('abc', 1::smallint, 200::smallint), '1')",
        "SELECT substring(convert_to('é', 'UTF8') FOR 1), substring('é' FOR 1)",
        (
            "SELECT encode(NULL::bytea, 'bad'), decode(NULL::text, 'bad'), "
            "encode('x'::bytea, NULL::text), decode('x', NULL::text)"
        ),
    ):
        assert antfly.execute(query).fetchone() == reference.execute(query).fetchone()

    for query, args, state in (
        (statement, (raw, 1, -1), "22011"),
        (read_byte, (raw, -1), "2202E"),
        (read_byte, (raw, len(raw)), "2202E"),
        (write_byte, (b"", 0, 0), "2202E"),
        (write_byte, (raw, len(raw), 0), "2202E"),
        (read_bit, (raw, -1), "2202E"),
        (read_bit, (raw, 2**63 - 1), "2202E"),
        (write_bit, (b"", 0, 1), "2202E"),
        (write_bit, (raw, len(raw) * 8, 2), "2202E"),
        (write_bit, (raw, 0, 2), "22023"),
        (write_bit, (raw, 0, -1), "22023"),
        ("SELECT bit_count(NULL)", (), "42725"),
        ("SELECT bit_count('a')", (), "42725"),
        ("SELECT get_bit('abc'::text, 1)", (), "42883"),
        ("SELECT set_bit('a'::bytea, 1, 0::bigint)", (), "42883"),
        ("SELECT get_byte('abc'::text, 1)", (), "42883"),
        ("SELECT get_byte('abc', 1::bigint)", (), "42883"),
        ("SELECT set_byte('abc', 1, 0::bigint)", (), "42883"),
        (direct, (b"\xff", "UTF8", "bad"), "22023"),
        (direct, (b"", "bad", "UTF8"), "22023"),
        (direct, (b"\xff", "UTF8", "SQL_ASCII"), "22021"),
        (direct, (b"\xff", "SQL_ASCII", "UTF8"), "22021"),
        (direct, (b"\xc0\x80", "UTF8", "UTF8"), "22021"),
        (direct, (b"\x81\x00", "WIN1250", "UTF8"), "22021"),
        (direct, ("€".encode() + b"\xff", "UTF8", "LATIN1"), "22021"),
        (direct, (b"\x00", "SQL_ASCII", "SQL_ASCII"), "22021"),
        (direct, (b"\x00", "WIN1252", "WIN1252"), "22021"),
        (direct, (b"\x00", "LATIN1", "WIN1252"), "22021"),
        (direct, (b"\x81", "WIN1250", "UTF8"), "22P05"),
        (direct, (b"\x8a", "LATIN2", "WIN1250"), "22P05"),
        (direct, (b"\xa6", "WIN1250", "LATIN2"), "22P05"),
        (direct, (b"\xaa", "WIN1251", "ISO_8859_5"), "22P05"),
        (direct, (b"\xa4", "ISO_8859_5", "WIN1251"), "22P05"),
        (direct, (b"\x98\x00", "WIN1251", "KOI8R"), "22021"),
        (direct, (b"a", "KOI8U", "KOI8R"), "42883"),
        (direct, (b"a", "WIN1251", "KOI8U"), "42883"),
        (direct, (b"a", "WIN1251", "WIN1250"), "42883"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x98", "WIN1251"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("ґ", "KOI8R"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("і", "WIN866"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("A", "CP1251"), "22023"),
        (direct, (b"\xe9", "LATIN1", "WIN1252"), "42883"),
        ("SELECT convert('abc'::text, 'UTF8', 'LATIN1')", (), "42883"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\xff", "UTF.8"), "22021"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x81", "Windows 1252"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("€", "ISO 8859-1"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("€", "ISO 8859-2"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("¡", "LATIN2"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x00", "LATIN2"), "22021"),
        ("SELECT convert_to(%s::text, %s)", ("\u0080", "WIN1250"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x00", "WIN1250"), "22021"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x81", "Windows 1250"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x83", "WIN1250"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x88", "WIN1250"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x90", "WIN1250"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x98", "WIN1250"), "22P05"),
        ("SELECT convert_to(%s::text, %s)", ("Ý", "ISO 8859-9"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x00", "LATIN5"), "22021"),
        ("SELECT convert_to(%s::text, %s)", ("¤", "ISO 8859-15"), "22P05"),
        ("SELECT convert_from(%s::bytea, %s)", (b"\x00", "LATIN9"), "22021"),
        ("SELECT convert_from(%s::bytea, %s)", (b"", "UTF.8x"), "22023"),
        (encode, (b"x", " hex"), "22023"),
        (decode, ("0 F", "hex"), "22023"),
        (decode, ("abc", "hex"), "22023"),
        (decode, (r"\x41", "hex"), "22023"),
        (decode, ("ab\v", "hex"), "22023"),
        (decode, ("YQ=", "base64"), "22023"),
        (decode, ("=AAA", "base64"), "22023"),
        (decode, ("YQ\f==", "base64"), "22023"),
        (decode, ("-_8=", "base64"), "22023"),
        (decode, (r"\400", "escape"), "22P02"),
        (decode, (r"\078", "escape"), "22P02"),
        (decode, (r"\00", "escape"), "22P02"),
        (decode, ("\\", "escape"), "22P02"),
        (encode, (b"x", "base64url"), "22023"),
        (decode, ("-_8=", "base64url"), "22023"),
    ):
        for conn in (reference, antfly):
            with pytest.raises(psycopg.Error) as failure:
                conn.execute(query, args)
            assert failure.value.sqlstate == state


def assert_strict_call_interoperability(antfly, reference, psycopg):
    # A literal NULL can suppress a volatile sibling. An input row that
    # happens to be NULL cannot hide an error evaluating another argument.
    folded = (
        "SELECT digest(gen_random_bytes(0), NULL::text), "
        "hmac(NULL::bytea, gen_random_bytes(0), 'sha256'), "
        "encrypt_iv(gen_random_bytes(0), 'key', NULL::bytea, 'aes'), "
        "crypt(encode(gen_random_bytes(0), 'hex'), NULL::text), "
        "gen_salt(encode(gen_random_bytes(0), 'hex'), NULL::integer), "
        "pgp_sym_encrypt(encode(gen_random_bytes(0), 'hex'), NULL::text), "
        "armor(gen_random_bytes(0), NULL::text[], ARRAY['value']), "
        "convert(gen_random_bytes(0), 'UTF8', NULL::text)"
    )
    for connection in (reference, antfly):
        assert connection.execute(folded).fetchone() == (None,) * 8
        for expression in (
            "convert(f.payload::bytea, 'UTF8', get_byte('x'::bytea, f.pos)::text)",
            "armor(f.payload::bytea, ARRAY['Key'], ARRAY[get_byte('x'::bytea, f.pos)::text])",
            "pgp_sym_encrypt(f.payload, 'pw', get_byte('x'::bytea, f.pos)::text)",
            "pgp_sym_decrypt('x'::bytea, f.payload, get_byte('x'::bytea, f.pos)::text)",
            "pgp_pub_encrypt(f.payload, 'x'::bytea, get_byte('x'::bytea, f.pos)::text)",
        ):
            query = (
                f"SELECT {expression} FROM "
                "unnest(ARRAY[NULL::text], ARRAY[%s::integer]) AS f(payload,pos)"
            )
            assert connection.execute(query, (0,), prepare=True).fetchone() == (None,)
            with pytest.raises(psycopg.Error) as failure:
                connection.execute(query, (1,), prepare=True)
            assert failure.value.sqlstate == "2202E", expression


def assert_armor_interoperability(antfly, reference, psycopg, plaintext, password):
    ciphertext = reference.execute(
        "SELECT pgp_sym_encrypt(%s, %s, 'cipher-algo=aes256')", (plaintext, password)
    ).fetchone()[0]
    for value in (b"", b"\x00", bytes(range(256)), ciphertext):
        expected = reference.execute("SELECT armor(%s)", (value,)).fetchone()[0]
        assert (
            antfly.execute("SELECT armor(%s)", (value,), prepare=True).fetchone()[0]
            == expected
        )
        assert (
            antfly.execute("SELECT dearmor(%s)", (expected,), prepare=True).fetchone()[
                0
            ]
            == value
        )

    # Mail reflow can separate the final padding characters or move
    # the checksum onto the same line as the final Base64 quartet.
    envelope = "-----BEGIN PGP MESSAGE-----\n\n{}\n-----END PGP MESSAGE-----\n"
    for body, value in (
        ("YQ== =8lcT", b"a"),
        ("YQ\n==\n=8lcT", b"a"),
        ("YQ=\n=\n=8lcT", b"a"),
        ("YQ = = =8lcT", b"a"),
        ("YWI=\t=oRot", b"ab"),
        ("YQ==\v=8lcT", b"a"),
        ("YWI=\f=oRot\v\f", b"ab"),
        ("YWJj\n\v=uhx7\n\f", b"abc"),
        ("YWJj \r\t=uhx7\t", b"abc"),
    ):
        for conn in (reference, antfly):
            assert conn.execute(
                "SELECT dearmor(%s)", (envelope.format(body),), prepare=True
            ).fetchone() == (value,)

    headers = ["Version", "Comment", "Comment", "X:Label", "X:"]
    values = ["Application 1", "", "second header", "a: b", "c"]
    statement = "SELECT armor(%s, %s::text[], %s::text[])"
    expected = reference.execute(statement, (ciphertext, headers, values)).fetchone()[0]
    armored = antfly.execute(
        statement, (ciphertext, headers, values), prepare=True
    ).fetchone()[0]
    assert armored == expected
    assert (
        reference.execute(
            "SELECT pgp_sym_decrypt(dearmor(%s), %s)", (armored, password)
        ).fetchone()[0]
        == plaintext
    )
    imported = "Mail export\r\n" + armored.replace("\n", "\r\n") + "End of export"
    assert (
        antfly.execute(
            "SELECT pgp_sym_decrypt(dearmor(%s), %s)",
            (imported, password),
            prepare=True,
        ).fetchone()[0]
        == plaintext
    )
    for conn in (reference, antfly):
        assert conn.execute(
            "SELECT armor(NULL::bytea), dearmor(NULL::text), "
            "armor('x'::bytea,NULL::text[], ARRAY['x']), pgp_key_id(NULL::bytea)"
        ).fetchone() == (None, None, None, None)
        for query in (
            "SELECT armor()",
            "SELECT armor(NULL::bytea, NULL::text[])",
            "SELECT armor(NULL::bytea, NULL::text[], NULL::text[], NULL::text[])",
            "SELECT dearmor()",
            "SELECT dearmor(NULL::text, NULL::text)",
            "SELECT pgp_key_id()",
            "SELECT pgp_key_id(NULL::bytea, NULL::bytea)",
            "SELECT armor(10)",
            "SELECT dearmor(NULL::bytea)",
            "SELECT pgp_key_id(NULL::text)",
            "SELECT pg_catalog.armor(NULL::bytea)",
            "SELECT pg_catalog.dearmor(NULL::text)",
            "SELECT pg_catalog.pgp_key_id(NULL::bytea)",
            "SELECT * FROM pgp_armor_headers()",
            "SELECT * FROM pgp_armor_headers(NULL::text, NULL::text)",
            "SELECT * FROM pgp_armor_headers(NULL::bytea)",
            "SELECT * FROM pg_catalog.pgp_armor_headers(NULL::text)",
        ):
            with pytest.raises(psycopg.Error) as failure:
                conn.execute(query)
            assert failure.value.sqlstate == "42883", (
                query,
                failure.value.diag.message_primary,
            )

    body = armored.splitlines()
    body[-2] = "=AAAA" if body[-2] != "=AAAA" else "=AAAB"
    header_query = "SELECT * FROM pgp_armor_headers(%s::text) WITH ORDINALITY"
    for conn in (reference, antfly):
        cursor = conn.execute(header_query, (None,), prepare=True)
        assert cursor.fetchall() == []
        assert [column.type_code for column in cursor.description] == [25, 25, 20]
    # A bare CR terminates headers even if Base64 starts on that line.
    for separator in ("\r", "\r\r\n"):
        mixed = armored.replace("\n\n", "\n" + separator, 1)
        for conn in (reference, antfly):
            assert conn.execute(
                "SELECT dearmor(%s)", (mixed,), prepare=True
            ).fetchone() == (ciphertext,)
            assert conn.execute(header_query, (mixed,), prepare=True).fetchall() == [
                (key, value, i)
                for i, (key, value) in enumerate(zip(headers, values), start=1)
            ]
    # dearmor skips mail headers, but pgp_armor_headers parses each one.
    folded = imported.replace("Comment: ", "Comment: mail\r\n continuation ")
    spaced = imported.replace("\r\n=", "\r\n \t=").replace(
        "\r\n-----END", " \r\n\r\n-----END"
    )
    reflowed = imported.replace("\r\n=", " =")
    compact = armored.replace(" PGP MESSAGE-----", "PGP MESSAGE-----")
    bare = armored.replace(" PGP MESSAGE-----", "-----")
    cr_bounds = armored.replace("\n", "\r", 1).rstrip("\n") + "\rtrailer"
    for message in (folded, spaced, reflowed, compact, bare, cr_bounds):
        for conn in (reference, antfly):
            assert conn.execute(
                "SELECT dearmor(%s)", (message,), prepare=True
            ).fetchone() == (ciphertext,)
    for message in (armored, imported, compact, bare, cr_bounds, "\n".join(body), None):
        expected_rows = reference.execute(header_query, (message,)).fetchall()
        cursor = antfly.execute(header_query, (message,), prepare=True)
        assert [col.name for col in cursor.description] == [
            "key",
            "value",
            "ordinality",
        ]
        assert cursor.fetchall() == expected_rows
    assert antfly.execute(
        "SELECT h.k, h.v FROM pgp_armor_headers(%s) AS h(k,v)", (armored,)
    ).fetchall() == list(zip(headers, values, strict=True))
    lateral = (
        "SELECT h.k, h.v, h.n FROM unnest(%s::text[]) AS m(body) "
        "CROSS JOIN LATERAL pgp_armor_headers(m.body) WITH ORDINALITY AS h(k,v,n)"
    )
    inputs = ([armored, None, imported],)
    assert (
        antfly.execute(lateral, inputs).fetchall()
        == reference.execute(lateral, inputs).fetchall()
    )
    for query, params, state in (
        (header_query, (folded,), "39000"),
        (header_query, (armored.replace("END PGP ", "END PGP\t"),), "39000"),
        ("SELECT dearmor(%s)", (armored.replace("BEGIN PGP ", "BEGIN PGP-"),), "39000"),
        (header_query, (armored.replace("Comment: ", "Comment:"),), "39000"),
        ("SELECT dearmor(%s)", ("\n".join(body),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("YWJj=uhx7"),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("YWJj =uhx8"),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("Y\fWJj =uhx7"),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("YWJj\v =uhx7"),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("YWJj\f=uhx8"),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("YWJj =uh\vx7"),), "39000"),
        ("SELECT dearmor(%s)", (envelope.format("YWJj =uhx7\n=uhx7"),), "39000"),
        (
            "SELECT dearmor(%s)",
            (armored[: armored.rindex("\n=")] + "\n-----END PGP MESSAGE-----",),
            "39000",
        ),
        (statement, (ciphertext, ["Comment"], ["雪"]), "22023"),
        (statement, (ciphertext, ["Comment: hidden"], ["note"]), "22023"),
        (statement, (ciphertext, ["A", ": "], ["x", "y"]), "22023"),
        (statement, (ciphertext, ["Comment"], [None]), "22004"),
        (statement, (ciphertext, ["Comment"], []), "2202E"),
        (statement, (ciphertext, [["Comment"]], [["note"]]), "2202E"),
    ):
        for conn in (reference, antfly):
            with pytest.raises(psycopg.Error) as failure:
                conn.execute(query, params)
            assert failure.value.sqlstate == state


def assert_key_id_interoperability(antfly, reference, psycopg, text, password):
    statement = "SELECT pgp_key_id(%s::bytea)"
    for conn in (reference, antfly):
        encrypted = conn.execute(
            "SELECT pgp_sym_encrypt(%s, %s)", (text, password)
        ).fetchone()[0]
        for consumer in (reference, antfly):
            assert consumer.execute(
                statement, (encrypted,), prepare=True
            ).fetchone() == ("SYMKEY",)

    # Hidden recipient, old-format recipient, public and secret RSA
    # subkeys, and an ElGamal subkey with synthetic public parameters.
    for packet in (
        None,
        "c109030000000000000000",
        "8409030123456789abcdef",
        "ce0d040000000001000c0ca1000511",
        "c70e040000000001000c0ca100051100",
        "ce0f040000000010000517000305000408",
    ):
        params = (bytes.fromhex(packet) if packet is not None else None,)
        expected = reference.execute(statement, params).fetchone()
        assert antfly.execute(statement, params, prepare=True).fetchone() == expected

    for invalid in (b"", b"invalid", bytes.fromhex("c109030123456789abcdef") * 2):
        for conn in (reference, antfly):
            with pytest.raises(psycopg.Error) as failure:
                conn.execute(statement, (invalid,))
            assert failure.value.sqlstate == "39000"


def assert_envelope_interoperability(antfly, reference, psycopg, text, password):
    # GnuPG 2.5.24 streaming binary input, AES256/SHA256, no compression,
    # ZIP and ZLIB. Both servers read the same external messages.
    for fixture in (
        "8c0d04090308956dcf77e90f037860d23d01b6662cf0cdeaa6f25681d456d3272053546adfa68fc1b2f681eb3f4a1a420586aa240ad546868135eadb9656a7642e09949a48fca94e7919012e59b9",
        "8c0d040903081fe0ca158e20cbfe60d2410131507f4881668506e61376555fadbac4c295000d572f01a25bea5171fa1c40bd524a7f2eec38daeb92fb2de8e0e7c4d71222cf9ca2c9a7a73d68e5b07481faea",
        "8c0d04090308e6789dc6711a471f60d24701ada4e30c80337e02da703d150bcf3168c2042292e1b10e0fb01d0a2cf7751ca6fe08da311591bee8316bd9fe66232ac715c57f8b10beb6bda749ade6982e989d9a90a56b19b8",
        # AES256/SHA256 algorithm-zero containers verified with PostgreSQL
        # 18.7, first definite length and then old-format indeterminate.
        "c30d04090308616263646566676800d2400141592232cbb14998b4a64f540e22b69b69e0431b3ba5245ee9bc0b9629a54a6ca7ba81fbd5ecc13ffafa650213b6d682c620ac50cafa3db919f344701c0bc9",
        "c30d04090308616263646566676800d23f0141592232cbb14998b4a64f540e22b69b69e0280ef07c543ce9bc0b965db45c6b3a3b0f96526250d47997af5e61647385b9bd3ad140b70c6953eeb7627a80",
    ):
        for db in (reference, antfly):
            assert db.execute(
                "SELECT pgp_sym_decrypt_bytea(%s, %s)",
                (bytes.fromhex(fixture), "fixture"),
                prepare=True,
            ).fetchone() == (b"test message",)

    # Multiple literal packets in one authenticated body. The first pair
    # spans a ZLIB boundary. The next keeps CR and LF in separate packets.
    for fixture, expected in (
        (
            "c30d04090308616263646566676800d24d0141592232cbb14998b4a64f540e22b69b69e0431d3916aa0724e1c9962bf486dab99db5d6d23bac830f3cc69c8dbde9d360e3dc1ddb47e27b1b2fd297d8f74681bcb0ad3370086d1db49a17e1",
            "test message",
        ),
        (
            "c30d04090308616263646566676800d23d0141592232cbb14998b4a64f540e22b69b69e040064f6e363ce9bc739be2d95b1faacf272bf541a8362c6c7034e90342ab8051132436f3d9b55897978a",
            "x\r\ny",
        ),
        (
            "c30d04090308616263646566676800d24a0141592232cbb14998b4a64f540e22b69b69e040054f6e363ce9bc7ff35aa50fd421506f42c8b3f61798eda2da44667637856121ad9ff7fb7b7a563650e82f89a849a3b793abb40066c3",
            b"test test message",
        ),
        # Named local-format literal and a mixed ZLIB stream ending in
        # an unknown format. Only the bytea interface accepts these.
        (
            "c30d04090308616263646566676800d2380141592232cbb14998b4a64f540e22b69b69e04003576d575e8abc0b9629d1d0127906d38bf8da31ef38b10508aa4dfc8835059330fed1ab",
            b"\x00\xff\r\n",
        ),
        (
            "c30d04090308616263646566676800d2490141592232cbb14998b4a64f540e22b69b69e043103916aa0724e9c9962bf486da4a034e2de38eba2dd7faa18e6aa6d312abac0a051644c2d99c71618ad63281750c40749c4515ff4f",
            b"test\x00\xff\r\n",
        ),
    ):
        for db in (reference, antfly):
            params = (bytes.fromhex(fixture), "fixture", "convert-crlf=1")
            binary = db.execute(
                "SELECT pgp_sym_decrypt_bytea(%s, %s, %s)", params, prepare=True
            ).fetchone()
            if isinstance(expected, bytes):
                assert binary == (expected,)
                with pytest.raises(psycopg.Error) as failure:
                    db.execute(
                        "SELECT pgp_sym_decrypt(%s, %s, %s)", params, prepare=True
                    )
                assert failure.value.sqlstate == "39000"
            else:
                assert binary == (expected.encode(),)
                assert db.execute(
                    "SELECT pgp_sym_decrypt(%s, %s, %s)", params, prepare=True
                ).fetchone() == (expected,)

    # PostgreSQL also accepts short partial lengths in session and
    # protected-data packets. Keep the packet contents and MDC intact.
    for suffix, value in (("", text), ("_bytea", bytes(range(64)))):
        remaining = reference.execute(
            f"SELECT pgp_sym_encrypt{suffix}(%s, %s, %s)",
            (value, password, "s2k-count=1024,sess-key=1,cipher-algo=aes256"),
            prepare=True,
        ).fetchone()[0]
        fragmented = bytearray()
        for tag in (0xC3, 0xD2):
            assert remaining[0] == tag and remaining[1] < 192
            end = 2 + remaining[1]
            fragmented.append(tag)
            for byte in remaining[2:end]:
                fragmented.extend((224, byte))
            fragmented.append(0)
            remaining = remaining[end:]
        assert not remaining
        statement = f"SELECT pgp_sym_decrypt{suffix}(%s, %s)"
        for db in (reference, antfly):
            assert db.execute(
                statement, (bytes(fragmented), password), prepare=True
            ).fetchone() == (value,)
        fragmented[-2] ^= 1
        for db in (reference, antfly):
            with pytest.raises(psycopg.Error) as failure:
                db.execute(statement, (bytes(fragmented), password), prepare=True)
            assert failure.value.sqlstate == "39000"

    marker = b"\xca\x03PGP"
    for producer in (reference, antfly):
        for suffix, value in (("", text), ("_bytea", b"\x00\xff" * 4096)):
            encrypted = producer.execute(
                f"SELECT pgp_sym_encrypt{suffix}(%s, %s, %s)",
                (value, password, "s2k-count=1024,sess-key=1,cipher-algo=aes256"),
                prepare=True,
            ).fetchone()[0]
            assert encrypted[0] == 0xC3 and encrypted[1] < 192
            size = encrypted[1]
            session, body = encrypted[2 : 2 + size], encrypted[2 + size :]
            statement = f"SELECT pgp_sym_decrypt{suffix}(%s, %s)"
            # Preserve the entire integrity-protected body. Only rewrite the
            # session packet header and add optional outer marker packets.
            for tag, width in ((0x8C, 1), (0x8D, 2), (0x8E, 4)):
                header = bytes([tag]) + size.to_bytes(width, "big")
                prefix = b"\xa8\x03PGP" + header + session + marker
                framed = prefix + body + marker
                for db in (reference, antfly):
                    assert db.execute(
                        statement, (framed, password), prepare=True
                    ).fetchone() == (value,)
            damaged = bytearray(framed)
            damaged[-len(marker) - 1] ^= 1
            for db in (reference, antfly):
                with pytest.raises(psycopg.Error) as failure:
                    db.execute(statement, (bytes(damaged), password), prepare=True)
                assert failure.value.sqlstate == "39000"


def assert_raw_aes_interoperability(antfly, reference, psycopg):
    # Include short, exact and oversized keys and IVs. The default IV is
    # all-zero in PostgreSQL, and ECB ignores an explicitly supplied IV.
    for mode, key_len, payload_len in (
        ("aes", 0, 0),
        ("AES-CBC", 9, 1),
        ("aes/pad:pkcs", 16, 16),
        ("aes", 17, 1),
        ("aes-ecb/pad:none", 24, 48),
        ("aes-cfb", 20, 8193),
        ("aes-ecb", 16, 8193),
        ("aes-cbc", 24, 8193),
        ("aes-ecb", 24, 8193),
        ("aes-cbc", 16, 8193),
        ("aes-ecb/pad:none", 32, 8192),
        ("aes-cbc/pad:none", 25, 32),
        ("rijndael-cbc", 32, 8193),
        ("AES-ECB", 16, 31),
        ("aes-ecb/PAD:NONE", 40, 0),
        ("rijndael-ecb/pad:none", 32, 48),
        ("aes-cfb", 32, 33),
        ("rijndael-cfb/pad:none", 16, 15),
        ("aes-cfb/pad:pkcs", 25, 0),
    ):
        key = bytes(range(key_len))
        data = (bytes(range(256)) * 33)[:payload_len]
        for iv in (None, b"ab", bytes(range(16)), bytes(range(33))):
            suffix = "_iv" if iv is not None else ""
            args = "%s::bytea,%s::bytea," + ("%s::bytea," if suffix else "") + "%s"
            options = (key, iv, mode) if suffix else (key, mode)
            encrypt = f"SELECT encrypt{suffix}({args})"
            decrypt = f"SELECT decrypt{suffix}({args})"
            expected = reference.execute(encrypt, (data, *options)).fetchone()[0]
            actual = antfly.execute(encrypt, (data, *options), prepare=True).fetchone()[
                0
            ]
            assert actual == expected
            assert antfly.execute(
                decrypt, (expected, *options), prepare=True
            ).fetchone() == (data,)
            assert reference.execute(decrypt, (actual, *options)).fetchone() == (data,)

    for conn in (reference, antfly):
        assert conn.execute(
            "SELECT encrypt(NULL::bytea,'k','bad'), decrypt('x',NULL::bytea,'bad'), "
            "encrypt_iv('v','k',NULL::bytea,'bad'), decrypt_iv('x','k','iv',NULL::text)"
        ).fetchone() == (None, None, None, None)
        for query, state in (
            ("SELECT encrypt('abc','key','aes-ctr')", "22023"),
            ("SELECT encrypt('abc','key','aes/pad:bad')", "22023"),
            ("SELECT encrypt('abc','key','aes/pad:none')", "39000"),
            ("SELECT decrypt('abc','key','aes')", "39000"),
            ("SELECT decrypt('','key','aes')", "39000"),
            (
                "SELECT decrypt_iv('aaaaaaaaaaaaaaaa','bbbbbbbbbbbbbbbb','ccc','aes')",
                "39000",
            ),
            ("SELECT encrypt('abc'::text,'key','aes')", "42883"),
            ("SELECT decrypt_iv('abc','key','iv'::text,'aes')", "42883"),
        ):
            with pytest.raises(psycopg.Error) as failure:
                conn.execute(query)
            assert failure.value.sqlstate == state


def assert_bcrypt_interoperability(antfly, reference, psycopg):
    sql = "SELECT crypt(%s::text, %s::text)"
    for producer, consumer in ((antfly, reference), (reference, antfly)):
        salt = producer.execute(
            "SELECT gen_salt(%s, %s::integer)", ("BF", 4), prepare=True
        ).fetchone()[0]
        assert len(salt) == 29 and salt.startswith("$2a$04$")
        for sample in ("", "same-é-雪", "a" * 72 + "suffix"):
            stored = producer.execute(sql, (sample, salt), prepare=True).fetchone()[0]
            assert len(stored) == 60 and stored.startswith(salt)
            assert consumer.execute(sql, (sample, stored), prepare=True).fetchone() == (
                stored,
            )
        defaults = producer.execute(
            "SELECT gen_salt('bf'), gen_salt('bf',0), gen_salt('bf',12)"
        ).fetchone()
        assert all(value.startswith("$2a$06$") for value in defaults[:2])
        assert defaults[0] != defaults[1]
        assert defaults[2].startswith("$2a$12$")
        assert producer.execute(
            "SELECT crypt(NULL,'bad'), crypt('x',NULL), gen_salt(NULL,3), gen_salt('bf',NULL)"
        ).fetchone() == (None, None, None, None)
        for statement, state in (
            ("SELECT gen_salt('bf',-1)", "22023"),
            ("SELECT gen_salt('bf',3)", "22023"),
            ("SELECT gen_salt('bf',32)", "22023"),
            ("SELECT gen_salt('bf',4::bigint)", "42883"),
            ("SELECT crypt('x','$2a$04$bad')", "22023"),
            ("SELECT crypt('x'::bytea,'salt')", "42883"),
        ):
            with pytest.raises(psycopg.Error) as failure:
                producer.execute(statement)
            assert failure.value.sqlstate == state
    # Refuse work above the synchronous provider limit before computing it.
    for statement in (
        "SELECT gen_salt('bf',13)",
        "SELECT crypt('sample','$2a$31$abcdefghijklmnopqrstuu')",
    ):
        with pytest.raises(psycopg.Error) as failure:
            antfly.execute(statement)
        assert failure.value.sqlstate == "54000"


def assert_legacy_md5_crypt_interoperability(antfly, reference, psycopg):
    # Only PostgreSQL generates the legacy setting. Antfly can recompute
    # existing SQL values during migration without issuing new MD5 salts.
    statement = "SELECT crypt(%s::text, %s::text)"
    for value in ("", "雪-plain", "p" * 16, "p" * 17, "x" * 73, "y" * 1024):
        stored = reference.execute(
            "SELECT crypt(%s::text, gen_salt('md5'))", (value,), prepare=True
        ).fetchone()[0]
        assert stored.startswith("$1$")
        for sample in (value, "different input"):
            args = (sample, stored)
            expected = reference.execute(statement, args, prepare=True).fetchone()
            assert antfly.execute(statement, args, prepare=True).fetchone() == expected
            assert (expected[0] == stored) == (sample == value)
    for sql, args, code in (
        ("SELECT gen_salt('md5')", (), "22023"),
        (statement, ("sample", "$1$setting"), "22023"),
        (statement, ("sample", stored[:-1]), "22023"),
        # The default scalar work budget binds before the absolute byte cap.
        (statement, ("y" * 4096, stored), "54000"),
        (statement, ("y" * 4097, stored), "54000"),
    ):
        with pytest.raises(psycopg.Error) as failure:
            antfly.execute(sql, args, prepare=True)
        assert failure.value.sqlstate == code


def assert_sha_crypt_interoperability(antfly, reference, psycopg, password):
    sql = "SELECT crypt(%s::text, %s::text)"
    for name, prefix, width in (("sha256crypt", "$5$", 43), ("SHA512CRYPT", "$6$", 86)):
        for producer, consumer in ((antfly, reference), (reference, antfly)):
            salts = producer.execute(
                "SELECT gen_salt(%s), gen_salt(%s,0), gen_salt(%s,1000), "
                "gen_salt(%s,1000000)",
                (name, name, name, name),
                prepare=True,
            ).fetchone()
            assert salts[0] != salts[1]
            assert all(
                len(s) == 31 and s.startswith(prefix + "rounds=5000$")
                for s in salts[:2]
            )
            # Exercise the highest accepted setting without hashing at that cost.
            upper = prefix + "rounds=1000000$"
            assert salts[3].startswith(upper) and len(salts[3]) == len(upper) + 16
            salt = salts[2]
            assert len(salt) == 31 and salt.startswith(prefix + "rounds=1000$")
            for sample in ("", "é-雪", password, "p" * 128, "p" * 129):
                stored = producer.execute(sql, (sample, salt), prepare=True).fetchone()[
                    0
                ]
                assert (
                    stored.startswith(salt + "$")
                    and len(stored) == len(salt) + 1 + width
                )
                assert consumer.execute(
                    sql, (sample, stored), prepare=True
                ).fetchone() == (stored,)
        for setting in (
            "",
            "abc",
            "rounds=999$salt",
            "rounds=-1001$salt",
            "rounds= -1234$salt",
            "rounds=+1234$salt",
            "rounds=001234$0123456789abcdef-extra",
        ):
            args = (password, prefix + setting)
            assert (
                antfly.execute(sql, args, prepare=True).fetchone()
                == reference.execute(sql, args, prepare=True).fetchone()
            )
        for db in (antfly, reference):
            for invalid in (-1, 999, 1_000_000_000):
                with pytest.raises(psycopg.Error) as failure:
                    db.execute(
                        "SELECT gen_salt(%s,%s::integer)", (name, invalid), prepare=True
                    )
                assert failure.value.sqlstate == "22023"
            for setting, code in (
                ("rounds=bad$salt", "42601"),
                ("rounds=-$salt", "42601"),
                ("rounds=-12x$salt", "42601"),
                ("salt!", "22023"),
            ):
                with pytest.raises(psycopg.Error) as failure:
                    db.execute(sql, (password, prefix + setting), prepare=True)
                assert failure.value.sqlstate == code
                assert password not in str(failure.value)
        for query, params in (
            (sql, (password, prefix + "rounds=1000001$abc")),
            (sql, ("p" * 4097, prefix + "abc")),
            ("SELECT gen_salt(%s,1000001)", (name,)),
        ):
            with pytest.raises(psycopg.Error) as failure:
                antfly.execute(query, params, prepare=True)
            assert failure.value.sqlstate == "54000"
            assert password not in str(failure.value)


def assert_hash_and_random_interoperability(antfly, reference, psycopg, text, key):
    # The return type and arity are portable. The value is local to the
    # SQL provider, which may differ from the reference server's OpenSSL.
    for conn in (reference, antfly):
        for binary in (False, True):
            cursor = conn.execute("SELECT fips_mode()", prepare=True, binary=binary)
            assert cursor.description[0].type_code == 16
            (enabled,) = cursor.fetchone()
            assert isinstance(enabled, bool)
            if conn is antfly:
                assert enabled is False
        with pytest.raises(psycopg.Error) as failure:
            conn.execute("SELECT fips_mode(true)")
        assert failure.value.sqlstate == "42883"

    for bits in (224, 256, 384, 512):
        statement = (
            f"SELECT sha{bits}(%s::bytea), pg_catalog.sha{bits}(%s::bytea), "
            f"digest(%s::bytea, 'sha{bits}')"
        )
        for payload in (b"", bytes(range(256)) * 33, None):
            params = (payload,) * 3
            expected = reference.execute(statement, params).fetchone()
            assert expected[0] == expected[1] == expected[2]
            if payload is not None:
                assert len(expected[0]) == bits // 8
            for binary in (False, True):
                cursor = antfly.execute(statement, params, prepare=True, binary=binary)
                assert [column.type_code for column in cursor.description] == [17] * 3
                assert cursor.fetchone() == expected

    for data, hmac_key, kind in (
        (text, key * 8, "text"),
        (bytes(range(256)) * 32, bytes(range(255)), "bytea"),
        (b"", b"", "bytea"),
    ):
        for algorithm in (
            "md5",
            "md5-sha1",
            "SM3",
            "sha1",
            "SHA2-224",
            "SHA2-256",
            "SHA2-384",
            "SHA2-512",
            "SHA2-512/224",
            "SHA2-512/256",
            "ripemd160",
            "RIPEMD-160",
            "rmd160",
            "ripemd",
            "SHA-224",
            "SHA-256",
            "sha384",
            "sha512",
            "sha512-224",
            "sha512-256",
            "SHA3-224",
            "SHA3-256",
            "sha3-384",
            "sha3-512",
            "ssl3-MD5",
            "SSL3-sha1",
            "blake2s256",
            "BLAKE2b-512",
            # PostgreSQL also resolves OpenSSL signature names as digest
            # aliases. The matching numeric signature OIDs remain invalid.
            "RSA-MD5",
            "md5WithRSAEncryption",
            "RSA-SM3",
            "sm3WithRSAEncryption",
            "RSA-RIPEMD160",
            "ripemd160WithRSA",
            "RSA-SHA1-2",
            *(f"RSA-SHA{size}" for size in (1, 224, 256, 384, 512)),
            *(f"sha{size}WithRSAEncryption" for size in (1, 224, 256, 384, 512)),
            *(f"RSA-SHA512/{size}" for size in (224, 256)),
            *(f"sha512-{size}WithRSAEncryption" for size in (224, 256)),
            *(f"RSA-SHA3-{size}" for size in (224, 256, 384, 512)),
            *(
                f"id-rsassa-pkcs1-v1_5-with-sha3-{size}"
                for size in (224, 256, 384, 512)
            ),
            # Canonical ASN.1 digest identifiers accepted by PostgreSQL's
            # OpenSSL provider for both digest and HMAC.
            "1.2.840.113549.2.5",
            "1.3.14.3.2.26",
            "1.3.36.3.2.1",
            "1.2.156.10197.1.401",
            "1.3.6.1.4.1.1722.12.2.2.8",
            "1.3.6.1.4.1.1722.12.2.1.16",
            *(f"2.16.840.1.101.3.4.2.{suffix}" for suffix in range(1, 11)),
        ):
            statement = (
                f"SELECT digest(%s::{kind}, %s), hmac(%s::{kind}, %s::{kind}, %s)"
            )
            params = (data, algorithm, data, hmac_key, algorithm)
            expected = reference.execute(statement, params).fetchone()
            case = f"digest/hmac {kind} size={len(data)} algorithm={algorithm}"
            try:
                received = antfly.execute(statement, params, prepare=True).fetchone()
            except psycopg.Error as error:
                error.add_note(case)
                raise
            assert received == expected, case

    for query in (
        "SELECT digest('abc', 'sha256'), hmac('abc', 'key', 'sha256')",
        "SELECT hmac('abc', 'key'::bytea, 'sha256')",
        "SELECT digest(NULL, 'unsupported'), hmac('abc', NULL::text, 'sha256'), gen_random_bytes(NULL)",
    ):
        assert antfly.execute(query).fetchone() == reference.execute(query).fetchone()

    for conn in (reference, antfly):
        for query, size in (
            ("SELECT gen_random_bytes(1)", 1),
            ("SELECT gen_random_bytes('32')", 32),
            ("SELECT gen_random_bytes(17::smallint)", 17),
            ("SELECT gen_random_bytes(1024)", 1024),
        ):
            assert len(conn.execute(query).fetchone()[0]) == size
        statement = "SELECT gen_random_bytes(%s)"
        first = conn.execute(statement, (32,), prepare=True).fetchone()[0]
        second = conn.execute(statement, (32,), prepare=True).fetchone()[0]
        assert len(first) == len(second) == 32
        assert first != second
        for query, state in (
            ("SELECT sha256('abc'::text)", "42883"),
            ("SELECT pg_catalog.sha512('a','b')", "42883"),
            ("SELECT digest('value', 'unsupported')", "22023"),
            ("SELECT digest('abc', 'SSL3-SHA-1')", "22023"),
            ("SELECT digest('abc', 'RSA-SHA512-224')", "22023"),
            ("SELECT hmac('abc', 'key', '1.2.840.113549.1.1.11')", "22023"),
            ("SELECT digest('abc', '2.16.840.1.101.3.4.2.01')", "22023"),
            ("SELECT hmac('abc', 'key', '1.2.840.113549.2.9')", "22023"),
            ("SELECT hmac('value'::text, 'key'::bytea, 'sha256')", "42883"),
            ("SELECT gen_random_bytes(0)", "39000"),
            ("SELECT gen_random_bytes(-1)", "39000"),
            ("SELECT gen_random_bytes(1025)", "39000"),
            ("SELECT gen_random_bytes(5::bigint)", "42883"),
        ):
            with pytest.raises(psycopg.Error) as failure:
                conn.execute(query)
            assert failure.value.sqlstate == state

    literal = psycopg.sql.SQL("SELECT hmac({}, {}, 'unsupported')").format(
        psycopg.sql.Literal(text), psycopg.sql.Literal(key)
    )
    with pytest.raises(psycopg.Error) as failure:
        antfly.execute(literal)
    assert failure.value.sqlstate == "22023"
    assert key not in str(failure.value)
    assert text not in str(failure.value)


@pytest.fixture
def pgcrypto_workspace(request):
    """Keep both servers and the disposable recipient keys on one test volume."""
    if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1":
        return Path(tempfile.gettempdir())

    from encrypted_volumes import record_volume_evidence

    root = request.getfixturevalue("encrypted_owner_workspace")
    assert root.is_mount() and Path(tempfile.gettempdir()).samefile(root)
    record_volume_evidence(request)
    return root


def _postgres_reference(monkeypatch):
    if not (
        os.environ.get("ANTFLY_PG_BIN")
        or shutil.which("initdb")
        or Path("/opt/homebrew/opt/postgresql@18/bin/initdb").exists()
    ):
        pytest.skip("PostgreSQL 18+ is required for the pgcrypto oracle")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from generate_sql_postgres_reference import postgres

    return postgres


@pytest.mark.postgres_integration
@pytest.mark.e2e_resource("antfly_process")
def test_pgcrypto_symmetric_values_through_pgwire(monkeypatch, pgcrypto_workspace):
    psycopg = pytest.importorskip("psycopg")
    postgres = _postgres_reference(monkeypatch)

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    success = False
    connection = {
        "host": "127.0.0.1",
        "port": server.pgwire_port,
        "dbname": "default",
        "user": "admin",
        "password": harness.AUTH_BOOTSTRAP_PASSWORD,
        "sslmode": "disable",
        "autocommit": True,
    }
    try:
        assert server.root.parent.samefile(pgcrypto_workspace)
        with (
            postgres(data_parent=pgcrypto_workspace) as reference,
            psycopg.connect(**connection) as antfly,
        ):
            # The interoperability matrix runs more distinct prepared shapes
            # than one pgwire session retains. Exercise statement eviction too.
            antfly.prepared_max = 32
            reference.execute("CREATE EXTENSION pgcrypto")
            password = secrets.token_hex(20)
            text = "雪-" + secrets.token_hex(20)
            assert_byte_codec_interoperability(antfly, reference, psycopg, password)
            assert_strict_call_interoperability(antfly, reference, psycopg)
            assert_armor_interoperability(antfly, reference, psycopg, text, password)
            assert_key_id_interoperability(antfly, reference, psycopg, text, password)
            assert_envelope_interoperability(antfly, reference, psycopg, text, password)
            assert_raw_aes_interoperability(antfly, reference, psycopg)
            assert_bcrypt_interoperability(antfly, reference, psycopg)
            assert_legacy_md5_crypt_interoperability(antfly, reference, psycopg)
            assert_sha_crypt_interoperability(antfly, reference, psycopg, password)
            assert_hash_and_random_interoperability(
                antfly, reference, psycopg, text, password
            )
            for digest, modes in (
                ("sha1", (0, 1)),
                ("md5", (0, 1, 3)),
                ("ripemd160", (0, 1, 3)),
            ):
                for mode in modes:
                    for session_key in (0, 1):
                        options = (
                            f"s2k-mode={mode},sess-key={session_key},s2k-digest-algo={digest},"
                            "cipher-algo=aes256,s2k-cipher-algo=aes128"
                        )
                        if mode == 3:
                            options += ",s2k-count=1024"
                        for suffix, data in (("", text), ("_bytea", b"\x00\xff\x7f")):
                            ciphertext = reference.execute(
                                f"SELECT pgp_sym_encrypt{suffix}(%s, %s, %s)",
                                (data, password, options),
                            ).fetchone()[0]
                            assert (
                                antfly.execute(
                                    f"SELECT pgp_sym_decrypt{suffix}(%s, %s)",
                                    (ciphertext, password),
                                ).fetchone()[0]
                                == data
                            )
                            decrypt = f"SELECT pgp_sym_decrypt{suffix}(%s, %s, %s)"
                            params = (ciphertext, password, options)
                            for db in (reference, antfly):
                                assert db.execute(decrypt, params).fetchone()[0] == data
            for malformed in (
                "sess-key=1=0",
                "unicode-mode=0 trailing",
                "convert-crlf=ok text",
                "s2k-mode=3=2",
                "s2k-count=1024 rest",
                "cipher-algo\r=aes256",
                "cipher-algo=aes256\r",
            ):
                for db in (reference, antfly):
                    with pytest.raises(psycopg.Error) as invalid:
                        db.execute(
                            "SELECT pgp_sym_encrypt(%s, %s, %s)",
                            (text, password, malformed),
                            prepare=True,
                        )
                    assert invalid.value.sqlstate == "39000"
            for weaker in (
                "s2k-mode=0",
                "s2k-mode=1",
                "disable-mdc=1",
                "disable-mdc=1x",
                "disable-mdc=-1",
                "disable-mdc=\f1",
                "disable-mdc=\v-1",
                "debug=1",
                "s2k-digest-algo=md5",
                "s2k-digest-algo=ripemd160",
                "cipher-algo=bf",
                "s2k-cipher-algo=3des",
                "compress-algo=3",
            ):
                with pytest.raises(psycopg.Error) as rejected:
                    antfly.execute(
                        "SELECT pgp_sym_encrypt(%s, %s, %s)", (text, password, weaker)
                    )
                assert rejected.value.sqlstate == "39000"
            for data in (text, "", b"", b"\x00\xff\x80\r\n", bytes(range(256)) * 100):
                is_text = isinstance(data, str)
                suffix = "" if is_text else "_bytea"
                kind = "text" if is_text else "bytea"
                encrypt = f"SELECT pgp_sym_encrypt{suffix}(%s::{kind}, %s::text)"
                decrypt = f"SELECT pgp_sym_decrypt{suffix}(%s::bytea, %s::text)"
                for src, dst in ((antfly, reference), (reference, antfly)):
                    message = src.execute(encrypt, (data, password)).fetchone()[0]
                    assert isinstance(message, bytes)
                    assert (
                        dst.execute(decrypt, (message, password)).fetchone()[0] == data
                    )
                damaged = message[:-1] + bytes([message[-1] ^ 128])
                for invalid, pw in ((damaged, password), (message, "wrong")):
                    with pytest.raises(psycopg.Error) as failure:
                        antfly.execute(decrypt, (invalid, pw))
                    assert failure.value.sqlstate == "39000"
                    assert password not in str(failure.value)
                    assert text not in str(failure.value)
            for src, dst in ((antfly, reference), (reference, antfly)):
                for suffix, data, kind in (
                    ("", text, "text"),
                    ("_bytea", b"\x00\xff", "bytea"),
                ):
                    encrypt = f"SELECT pgp_sym_encrypt{suffix}(%s::{kind}, %s::text, %s::text)"
                    decrypt = (
                        f"SELECT pgp_sym_decrypt{suffix}(%s::bytea, %s::text, %s::text)"
                    )
                    for option, cipher_id, hash_id in (
                        ("s2k-mode=3,disable-mdc=0", 7, 2),
                        ("s2k-mode=\r3,s2k-count=\f1024,sess-key=\v0", 7, 2),
                        ("s2k-mode=+03_0,disable-mdc=off,debug=0", 7, 2),
                        ("s2k-mode=3x,s2k-count=1025extra,disable-mdc=0junk", 7, 2),
                        ("cipher-algo=aes", 7, 2),
                        ("cipher-algo=aes192", 8, 2),
                        ("CIPHER-ALGO = AES256 ", 9, 2),
                        ("cipher-algo=aes128,s2k-digest-algo=sha256", 7, 8),
                        ("cipher-algo=aes256,s2k-digest-algo=sha256", 9, 8),
                        ("cipher-algo=aes128,s2k-digest-algo=sha-1", 7, 2),
                        ("cipher-algo=aes256,s2k-digest-algo=sha384", 9, 9),
                        ("cipher-algo=aes256,s2k-digest-algo=SHA512", 9, 10),
                        # Direct keys use the explicit S2K cipher in either order.
                        ("s2k-cipher-algo=aes256", 9, 2),
                        ("cipher-algo=aes256,s2k-cipher-algo=aes128", 7, 2),
                        ("s2k-cipher-algo=aes128,cipher-algo=aes256", 7, 2),
                        ("cipher-algo=aes128,s2k-cipher-algo=aes256", 9, 2),
                        ("cipher-algo=aes256,s2k-cipher-algo=aes192,sess-key=0", 8, 2),
                        (
                            "cipher-algo=aes192,s2k-cipher-algo=aes256,"
                            "sess-key=1,sess-key=0",
                            9,
                            2,
                        ),
                    ):
                        msg = src.execute(
                            encrypt, (data, password, option), prepare=True, binary=True
                        ).fetchone()[0]
                        assert msg[:6] == bytes((0xC3, 13, 4, cipher_id, 3, hash_id))
                        assert msg[15] == 0xD2
                        assert (
                            dst.execute(
                                decrypt,
                                (msg, password, "cipher-algo=aes128"),
                                prepare=True,
                            ).fetchone()[0]
                            == data
                        )
                    # PostgreSQL treats expect-* as diagnostic hints. A
                    # mismatch changes neither the packet nor the SQL value.
                    diagnostics = (
                        "EXPECT-CIPHER-ALGO=aes128,expect-disable-mdc=1,"
                        "expect-compress-algo=1,expect-sess-key=1,expect-s2k-mode=0,"
                        "expect-s2k-count=1024,expect-s2k-digest-algo=sha1,"
                        "expect-s2k-cipher-algo=aes192,expect-unicode-mode=1"
                    )
                    options = "cipher-algo=aes256,s2k-digest-algo=sha512," + diagnostics
                    msg = src.execute(encrypt, (data, password, options)).fetchone()[0]
                    assert msg[:6] == bytes((0xC3, 13, 4, 9, 3, 10))
                    assert msg[15] == 0xD2  # Integrity-protected data
                    assert dst.execute(
                        decrypt, (msg, password, diagnostics), prepare=True
                    ).fetchone() == (data,)
                    cipher_ids = {"aes": 7, "aes128": 7, "aes192": 8, "aes256": 9}
                    for payload_cipher, wrapping_cipher, packet_size, digest in (
                        ("aes128", "aes256", 30, "sha1"),
                        ("aes192", "aes256", 38, "sha1"),
                        ("aes128", "aes192", 30, "sha1"),
                        ("aes256", "aes", 46, "sha1"),
                        ("aes256", "aes128", 46, "sha1"),
                        ("aes256", "aes128", 46, "sha512"),
                    ):
                        options = (
                            f"cipher-algo={payload_cipher},sess-key=1,"
                            f"s2k-cipher-algo={wrapping_cipher},s2k-digest-algo={digest}"
                        )
                        msg = src.execute(
                            encrypt, (data, password, options)
                        ).fetchone()[0]
                        assert msg[:4] == bytes(
                            (0xC3, packet_size, 4, cipher_ids[wrapping_cipher])
                        )
                        assert (
                            dst.execute(decrypt, (msg, password, "")).fetchone()[0]
                            == data
                        )
                    # PostgreSQL validates a saved options string, then
                    # reads the actual algorithms from the AES message.
                    msg = src.execute(
                        encrypt,
                        (
                            data,
                            password,
                            "cipher-algo=aes256,sess-key=1,s2k-cipher-algo=aes192,"
                            "s2k-count=1024,compress-algo=2",
                        ),
                    ).fetchone()[0]
                    for hint in ("BF", "blowfish", "3des", "cast5", "twofish"):
                        options = (
                            f"cipher-algo={hint},s2k-cipher-algo={hint},compress-algo=3"
                        )
                        assert dst.execute(
                            decrypt, (msg, password, options), prepare=True
                        ).fetchone() == (data,)
                    for invalid in (
                        "cipher-algo=cast",
                        "s2k-cipher-algo=des3",
                        "compress-algo=4",
                    ):
                        with pytest.raises(psycopg.Error) as rejected:
                            dst.execute(decrypt, (msg, password, invalid), prepare=True)
                        assert rejected.value.sqlstate == "39000"
                    for count, code in ((1024, 0), (1025, 1), (12345, 57)):
                        msg = src.execute(
                            encrypt, (data, password, f"s2k-count={count}")
                        ).fetchone()[0]
                        assert msg[14] == code
                        assert (
                            dst.execute(
                                decrypt, (msg, password, "s2k-count=1024")
                            ).fetchone()[0]
                            == data
                        )
                    for option, diagnostic in (
                        ("expect-debug=1", "Illegal argument to function"),
                        ("expect-cipher-algo=", "Illegal argument to function"),
                        ("s2k-count=1023", "Illegal argument to function"),
                        ("s2k-count=65011713", "Illegal argument to function"),
                        ("s2k-digest-algo=unknown", "Unsupported digest algorithm"),
                        ("s2k-digest-algo=", "Illegal argument to function"),
                        ("cipher-algo=unknown", "Unsupported cipher algorithm"),
                        ("s2k-cipher-algo=aes-256", "Unsupported cipher algorithm"),
                    ):
                        with pytest.raises(psycopg.Error) as rejected:
                            src.execute(encrypt, (data, password, option))
                        assert rejected.value.sqlstate == "39000"
                        assert rejected.value.diag.message_primary == diagnostic
                    assert (
                        src.execute(encrypt, (data, password, None)).fetchone()[0]
                        is None
                    )
                    assert (
                        src.execute(decrypt, (msg, password, None)).fetchone()[0]
                        is None
                    )
            for src, dst in ((antfly, reference), (reference, antfly)):
                text_lines = "雪\nfirst\r\nsecond\rlast\n\r"
                stored_lines = "雪\r\nfirst\r\r\nsecond\rlast\r\n\r"
                text_message = src.execute(
                    "SELECT pgp_sym_encrypt(%s::text, %s, 'convert-crlf=1')",
                    (text_lines, password),
                ).fetchone()[0]
                for option, expected in (
                    ("convert-crlf=1", text_lines),
                    ("convert-crlf=0", stored_lines),
                ):
                    assert (
                        dst.execute(
                            "SELECT pgp_sym_decrypt(%s::bytea, %s, %s)",
                            (text_message, password, option),
                        ).fetchone()[0]
                        == expected
                    )
                alternate = dst.execute(
                    "SELECT pgp_sym_decrypt_bytea(%s::bytea, %s, 'convert-crlf=1')",
                    (text_message, password),
                ).fetchone()[0]
                assert alternate == stored_lines.encode()
                binary_message = src.execute(
                    "SELECT pgp_sym_encrypt_bytea(%s::bytea, %s, 'convert-crlf=1')",
                    (b"\x00\n\r\n\xff", password),
                ).fetchone()[0]
                assert (
                    dst.execute(
                        "SELECT pgp_sym_decrypt_bytea(%s::bytea, %s, 'convert-crlf=1')",
                        (binary_message, password),
                    ).fetchone()[0]
                    == b"\x00\n\r\n\xff"
                )

            for conn in (reference, antfly):
                for option in (
                    "compress-level=-1",
                    "compress-level=10x",
                    "compress-algo=2 tail",
                    "compress-level=1=2",
                ):
                    with pytest.raises(psycopg.Error) as failure:
                        conn.execute(
                            "SELECT pgp_sym_encrypt(%s, %s, %s)",
                            (text, password, option),
                        )
                    assert failure.value.sqlstate == "39000"

            compressed_text = "雪\nfirst\r\nsecond\rlast\n\r" * 2500
            compressed_binary = random.Random(1).randbytes(32 * 1024)
            for src, dst in ((antfly, reference), (reference, antfly)):
                option_text = compressed_text[:10000]
                for options, compressed in (
                    ("compress-algo=+1zip,compress-level=9junk", True),
                    ("compress-algo=2_1,compress-level=9_0", True),
                    ("compress-algo=2,compress-level=none", False),
                    ("compress-algo=0_2", False),
                ):
                    message = src.execute(
                        "SELECT pgp_sym_encrypt(%s::text, %s, %s)",
                        (option_text, password, options),
                        prepare=True,
                    ).fetchone()[0]
                    assert (len(message) < 4096) == compressed
                    assert dst.execute(
                        "SELECT pgp_sym_decrypt(%s::bytea, %s, %s)",
                        (message, password, options),
                        prepare=True,
                    ).fetchone() == (option_text,)
                for algorithm in (1, 2):
                    options = f"compress-algo={algorithm},s2k-count=1024"
                    message = src.execute(
                        "SELECT pgp_sym_encrypt(%s::text, %s, %s)",
                        (compressed_text, password, options + ",convert-crlf=1"),
                    ).fetchone()[0]
                    assert len(message) < 4096
                    assert (
                        dst.execute(
                            "SELECT pgp_sym_decrypt(%s::bytea, %s, 'convert-crlf=1')",
                            (message, password),
                        ).fetchone()[0]
                        == compressed_text
                    )
                    message = src.execute(
                        "SELECT pgp_sym_encrypt_bytea(%s::bytea, %s, %s)",
                        (compressed_binary, password, options + ",compress-level=1"),
                    ).fetchone()[0]
                    assert (
                        dst.execute(
                            "SELECT pgp_sym_decrypt_bytea(%s::bytea, %s)",
                            (message, password),
                        ).fetchone()[0]
                        == compressed_binary
                    )
            for src, dst in ((antfly, reference), (reference, antfly)):
                for suffix, data in (("", text), ("_bytea", text.encode())):
                    kind = "bytea" if suffix else "text"
                    encrypt = f"SELECT pgp_sym_encrypt{suffix}(%s::{kind}, %s::text)"
                    decrypt = f"SELECT pgp_sym_decrypt{suffix}(%s::bytea, %s::text)"
                    message = src.execute(encrypt, (data, " ")).fetchone()[0]
                    assert dst.execute(decrypt, (message, " ")).fetchone()[0] == data
                    for sql, arg in (
                        (encrypt, data),
                        (decrypt, message),
                        (decrypt, b""),
                    ):
                        with pytest.raises(psycopg.Error) as failure:
                            dst.execute(sql, (arg, ""))
                        assert failure.value.sqlstate == "39000"
                        assert (
                            failure.value.diag.message_primary
                            == "Illegal argument to function"
                        )
                    for sql in (encrypt, decrypt):
                        assert dst.execute(sql, (None, "")).fetchone()[0] is None
            # PostgreSQL emits a UTF-8 literal packet for unicode-mode and
            # can split large literal and encrypted packets into fragments.
            unicode_text = ("雪 résumé 🗝️\r\n" + text) * 512
            unicode_packet = reference.execute(
                "SELECT pgp_sym_encrypt(%s, %s, 'unicode-mode=1,cipher-algo=aes256')",
                (unicode_text, password),
            ).fetchone()[0]
            assert unicode_packet[15] == 0xD2
            assert 224 <= unicode_packet[16] < 255
            assert antfly.execute(
                "SELECT pgp_sym_decrypt(%s, %s), pgp_sym_decrypt_bytea(%s, %s)",
                (unicode_packet, password, unicode_packet, password),
            ).fetchone() == (unicode_text, unicode_text.encode())
            notices = []
            reference.add_notice_handler(
                lambda notice: notices.append(notice.message_primary)
            )
            for source in (reference, antfly):
                for suffix, data, kind in (
                    ("", unicode_text, "text"),
                    ("_bytea", unicode_text.encode(), "bytea"),
                ):
                    for option, unicode_literal in (
                        ("unicode-mode=0", False),
                        ("unicode-mode=1", not suffix),
                        ("unicode-mode=1,unicode-mode=0", False),
                    ):
                        message = source.execute(
                            f"SELECT pgp_sym_encrypt{suffix}(%s::{kind}, %s, %s)",
                            (data, password, option),
                        ).fetchone()[0]
                        # PostgreSQL reports a notice if its observed
                        # literal mode differs from expect-unicode-mode.
                        for expected in (unicode_literal, not unicode_literal):
                            notices.clear()
                            assert (
                                reference.execute(
                                    f"SELECT pgp_sym_decrypt{suffix}(%s, %s, %s)",
                                    (
                                        message,
                                        password,
                                        f"expect-unicode-mode={int(expected)}",
                                    ),
                                ).fetchone()[0]
                                == data
                            )
                            assert any(
                                "unicode_mode" in notice for notice in notices
                            ) == (expected != unicode_literal)
            antfly.execute("CREATE TABLE vault (id BIGINT PRIMARY KEY, secret bytea)")
            antfly.execute(
                "INSERT INTO vault (id, secret) VALUES (1, pgp_sym_encrypt(%s, %s))",
                (text, password),
            )
            stored = antfly.execute("SELECT secret FROM vault WHERE id = 1").fetchone()[
                0
            ]
            assert (
                reference.execute(
                    "SELECT pgp_sym_decrypt(%s, %s)", (stored, password)
                ).fetchone()[0]
                == text
            )
            assert (
                antfly.execute(
                    "SELECT pgp_sym_decrypt(secret, %s) FROM vault WHERE id = 1",
                    (password,),
                ).fetchone()[0]
                == text
            )
            # Use the same parameter-only expressions admitted for protected
            # point writes. Compare persisted bytes, not only SELECT outputs.
            reference.execute(
                "CREATE TABLE vault (id BIGINT PRIMARY KEY, secret bytea)"
            )
            for statement, args in (
                (
                    "INSERT INTO vault (id, secret) VALUES (2, digest(%s::bytea, 'sha256'))",
                    (text.encode(),),
                ),
                (
                    "UPDATE vault SET secret = hmac(convert_to(%s::text, 'UTF8'), "
                    "%s::bytea, 'sha256') WHERE id = 2",
                    (text, password.encode()),
                ),
                (
                    "UPDATE vault SET secret = encrypt_iv(%s::bytea, %s::bytea, "
                    "%s::bytea, 'aes-cbc') WHERE id = 2",
                    (text.encode(), secrets.token_bytes(32), secrets.token_bytes(16)),
                ),
            ):
                for conn in (reference, antfly):
                    assert conn.execute(statement, args, prepare=True).rowcount == 1
                value = "SELECT secret FROM vault WHERE id = 2"
                expected = reference.execute(value).fetchone()[0]
                assert antfly.execute(value, binary=True).fetchone() == (expected,)
            first, second = antfly.execute(
                "SELECT pgp_sym_encrypt(%s, %s), pgp_sym_encrypt(%s, %s)",
                (text, password, text, password),
            ).fetchone()
            assert first != second
            # The raw SQL text itself contains both markers on this error
            # path; parameter redaction alone would leave them in query logs.
            literal = psycopg.sql.SQL(
                "SELECT pgp_sym_decrypt(pgp_sym_encrypt({}, {}), 'wrong')"
            ).format(psycopg.sql.Literal(text), psycopg.sql.Literal(password))
            with pytest.raises(psycopg.Error) as failure:
                antfly.execute(literal)
            assert failure.value.sqlstate == "39000"
            assert password not in str(failure.value)
            assert text not in str(failure.value)
            assert password not in server.log_path.read_text(errors="replace")
            assert text not in server.log_path.read_text(errors="replace")
        server.pause()
        assert_no_cleartext(
            server.root, (password.encode(), text.split("-", 1)[1].encode())
        )
        server.restart()
        with psycopg.connect(**connection) as reopened:
            assert reopened.execute(value, binary=True).fetchone() == (expected,)
            assert reopened.execute(
                "SELECT secret, pgp_sym_decrypt(secret, %s) FROM vault WHERE id = 1",
                (password,),
            ).fetchone() == (stored, text)
        success = True
    finally:
        server.stop(test_failed=not success)


def _large_recipient_keys(width):
    # GnuPG builds without a large secure memory pool silently clamp RSA
    # to 4096 bits. Generate a disposable RSA key with OpenSSL and frame
    # it as v4 test packets for the PostgreSQL oracle. There is no trust
    # chain here. Only the public packets go to Antfly.
    if not shutil.which("openssl"):
        pytest.skip("requires OpenSSL for large RSA fixtures")
    key = subprocess.run(
        ["openssl", "genrsa", str(width)],
        capture_output=True,
        check=True,
        timeout=300,
    ).stdout
    parts = (
        subprocess.run(
            ["openssl", "rsa", "-text", "-noout"],
            input=key,
            capture_output=True,
            check=True,
            timeout=15,
        )
        .stdout.decode("ascii")
        .replace("\n    ", "")
    )
    fields = dict(line.split(":", 1) for line in parts.splitlines() if ":" in line)

    def integer(name):
        return int(fields[name].replace(":", ""), 16)

    assert int(fields["publicExponent"].split()[0]) == 65537
    assert integer("modulus").bit_length() == width
    return _recipient_packets(
        integer("modulus"),
        integer("privateExponent"),
        integer("prime1"),
        integer("prime2"),
    )


def _recipient_packets(modulus, exponent, p, q):
    """Frame a disposable RSA test key with public exponent 65537."""

    def mpi(n):
        bits = n.bit_length()
        return bits.to_bytes(2, "big") + n.to_bytes((bits + 7) // 8, "big")

    def packet(tag, body):
        return bytes([0x81 | (tag << 2)]) + len(body).to_bytes(2, "big") + body

    params = mpi(modulus) + mpi(65537)
    primary = bytes([4, 0, 0, 0, 1, 3]) + params
    subkey = bytes([4, 0, 0, 0, 2, 1]) + params
    secret = mpi(exponent) + mpi(p) + mpi(q) + mpi(pow(p, -1, q))
    suffix = b"\x00" + secret + (sum(secret) % 65536).to_bytes(2, "big")
    public = packet(6, primary) + packet(14, subkey)
    private = packet(5, primary + suffix) + packet(7, subkey + suffix)
    return public, private, None


def _recipient_keys(primary, width):
    if width > 4096:
        return _large_recipient_keys(width)
    with tempfile.TemporaryDirectory(prefix="afpg-") as home:
        command = ["gpg", "--homedir", home, "--no-options", "--batch"]
        if primary in ("DSA", "RSA", "DSA2048", "RSA2048"):
            # Only the signing primary uses the older width. The RSA
            # encryption subkey always uses the requested recipient width.
            primary_width = 2048 if primary.endswith("2048") else width
            primary = primary.removesuffix("2048")
            command.append("--rfc4880")
            primary_spec = f"Key-Type: {primary}\nKey-Length: {primary_width}"
        else:
            algorithm = "EDDSA" if primary == "Ed25519" else "ECDSA"
            primary_spec = f"Key-Type: {algorithm}\nKey-Curve: {primary}"
        try:
            subprocess.run(
                [*command, "--generate-key"],
                input=f"""%no-protection
{primary_spec}
Key-Usage: sign
Subkey-Type: RSA
Subkey-Usage: encrypt
Subkey-Length: {width}
Name-Real: Antfly SQL Fixture
Expire-Date: 0
%commit
""",
                text=True,
                check=True,
                capture_output=True,
                timeout=90,
            )
            public = subprocess.check_output([*command, "--export"], timeout=15)
            if primary in ("RSA", "DSA"):
                # Old and new headers for these primary sizes both have
                # three bytes. Verify GnuPG honored the fixture width.
                assert public[0] in (0x99, 0xC6) and public[3] == 4
                assert int.from_bytes(public[9:11], "big") == primary_width
            certificate = subprocess.check_output(
                [*command, "--armor", "--export"], text=True, timeout=15
            )
            private = subprocess.check_output(
                [*command, "--export-secret-keys"], timeout=15
            )
        finally:
            subprocess.run(
                ["gpgconf", "--homedir", home, "--kill", "gpg-agent"],
                check=True,
                timeout=15,
            )
    return public, private, certificate


def _fragment_rsa_subkey(public, width):
    # The disposable fixture has one v4 RSA encryption subkey with
    # exponent 65537. Reframe its packet, leaving the signed bytes intact.
    size = 6 + 2 + width // 8 + 5
    header = b"\xb9" + size.to_bytes(2, "big")
    if header not in public:
        header = bytes([0xCE, 192 + ((size - 192) >> 8), (size - 192) & 255])
    start = public.index(header + b"\x04")
    end = start + len(header) + size
    body = public[start + len(header) : end]
    assert body[5] in (1, 2) and int.from_bytes(body[6:8], "big") == width
    assert body.endswith(b"\x00\x11\x01\x00\x01")
    split = 1 << ((width // 8).bit_length() - 1)
    tail = size - split
    final_length = (
        bytes([tail])
        if tail < 192
        else bytes([192 + ((tail - 192) >> 8), (tail - 192) & 255])
    )
    return (
        public[:start]
        + bytes([0xCE, 224 + split.bit_length() - 1])
        + body[:split]
        + final_length
        + body[split:]
        + public[end:]
    )


@pytest.mark.postgres_integration
@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "primary,width",
    [
        ("RSA", 3072),
        ("RSA", 4096),
        ("DSA", 3072),
        ("DSA2048", 3072),
        ("RSA2048", 3072),
        ("Ed25519", 3072),
        ("RSA", 6144),
        ("RSA", 8192),
        ("nistp256", 3072),
        ("nistp384", 3072),
        ("nistp521", 3072),
        ("secp256k1", 3072),
        ("brainpoolP256r1", 3072),
        ("brainpoolP384r1", 3072),
        ("brainpoolP512r1", 3072),
    ],
)
def test_pgcrypto_public_recipient_through_pgwire(
    monkeypatch, primary, width, pgcrypto_workspace
):
    """Use a disposable recipient. Only PostgreSQL receives the private key."""
    psycopg = pytest.importorskip("psycopg")
    if width <= 4096 and (not shutil.which("gpg") or not shutil.which("gpgconf")):
        pytest.skip("requires GnuPG for disposable recipient keys")
    postgres = _postgres_reference(monkeypatch)

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    public, private, certificate = _recipient_keys(primary, width)
    server = harness.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    success = False
    connection = {
        "host": "127.0.0.1",
        "port": server.pgwire_port,
        "dbname": "default",
        "user": "admin",
        "password": harness.AUTH_BOOTSTRAP_PASSWORD,
        "sslmode": "disable",
        "autocommit": True,
    }
    try:
        assert server.root.parent.samefile(pgcrypto_workspace)
        with (
            postgres(data_parent=pgcrypto_workspace) as reference,
            psycopg.connect(**connection) as antfly,
        ):
            reference.execute("CREATE EXTENSION pgcrypto")
            if certificate is None:
                certificate = reference.execute(
                    "SELECT armor(%s)", (public,)
                ).fetchone()[0]
            expected = reference.execute("SELECT pgp_key_id(%s)", (public,)).fetchone()
            # PostgreSQL skips tag-61 comments, including a fragmented
            # prefix. The selected recipient must remain unchanged.
            fragmented = (
                bytes.fromhex("fde141420143")
                + _fragment_rsa_subkey(public, width)
                + bytes.fromhex("fd03414243")
            )
            for db in (reference, antfly):
                assert (
                    db.execute(
                        "SELECT pgp_key_id(%s)", (fragmented,), prepare=True
                    ).fetchone()
                    == expected
                )
            for suffix, value in (
                ("", "snow 雪-" + secrets.token_hex(16)),
                ("_bytea", bytes(range(256)) * 32),
            ):
                for db in (reference, antfly):
                    ciphertext = db.execute(
                        f"SELECT pgp_pub_encrypt{suffix}(%s,%s)",
                        (value, fragmented),
                        prepare=True,
                    ).fetchone()[0]
                    assert reference.execute(
                        f"SELECT pgp_pub_decrypt{suffix}(%s,%s)",
                        (ciphertext, private),
                        prepare=True,
                    ).fetchone() == (value,)
                for profile in (
                    None,
                    "cipher-algo=aes192,compress-algo=1",
                    "cipher-algo=aes256,compress-algo=2,unicode-mode=1",
                ):
                    params = (
                        (value, public) if profile is None else (value, public, profile)
                    )
                    query = (
                        f"SELECT pgp_pub_encrypt{suffix}("
                        + ",".join(["%s"] * len(params))
                        + ")"
                    )
                    first, second = (
                        antfly.execute(query, params, prepare=True).fetchone()[0]
                        for _ in range(2)
                    )
                    assert first != second
                    for db in (reference, antfly):
                        assert (
                            db.execute(
                                "SELECT pgp_key_id(%s)", (first,), prepare=True
                            ).fetchone()
                            == expected
                        )
                    assert reference.execute(
                        f"SELECT pgp_pub_decrypt{suffix}(%s,%s)",
                        (first, private),
                        prepare=True,
                    ).fetchone() == (value,)
                    damaged = first[:-1] + bytes([first[-1] ^ 1])
                    with pytest.raises(psycopg.Error):
                        reference.execute(
                            f"SELECT pgp_pub_decrypt{suffix}(%s,%s)", (damaged, private)
                        )
            assert antfly.execute(
                "SELECT pgp_pub_encrypt(NULL::text,'bad'::bytea),pgp_pub_encrypt_bytea('data'::bytea,NULL::bytea)"
            ).fetchone() == (None, None)
            for invalid in (public[:-1], public + public, b"", b"not a key"):
                with pytest.raises(psycopg.Error) as failure:
                    antfly.execute(
                        "SELECT pgp_pub_encrypt('value',%s)", (invalid,), prepare=True
                    )
                assert failure.value.sqlstate == "39000"
            with pytest.raises(psycopg.Error) as failure:
                antfly.execute("SELECT pgp_pub_encrypt('value','key'::text)")
            assert failure.value.sqlstate == "42883"

            # A malformed certificate must not echo a literal plaintext in
            # diagnostics or leave it in the stopped server's query logs.
            marker = secrets.token_hex(32)
            invalid_query = psycopg.sql.SQL(
                "SELECT pgp_pub_encrypt({}, 'bad key'::bytea)"
            ).format(psycopg.sql.Literal(marker))
            with pytest.raises(psycopg.Error) as failure:
                antfly.execute(invalid_query)
            assert failure.value.sqlstate == "39000"
            assert marker not in str(failure.value)

            # Store a value addressed to the external recipient. Neither
            # the SQL statement nor the restart needs a local private key.
            assert reference.execute(
                "SELECT dearmor(%s)", (certificate,), prepare=True
            ).fetchone() == (public,)
            antfly.execute("CREATE TABLE inbox (id BIGINT PRIMARY KEY, body bytea)")
            antfly.execute(
                "INSERT INTO inbox (id, body) VALUES "
                "(1, pgp_pub_encrypt(%s, dearmor(%s), 'cipher-algo=aes256'))",
                (marker, certificate),
                prepare=True,
            )
            stored = antfly.execute("SELECT body FROM inbox WHERE id = 1").fetchone()[0]
            antfly.close()
            server.pause()
            assert_no_cleartext(server.root, (marker.encode(),))
            server.restart()
            with psycopg.connect(**connection) as reopened:
                recovered, recipient = reopened.execute(
                    "SELECT body, pgp_key_id(body) FROM inbox WHERE id = 1"
                ).fetchone()
                assert (recovered, recipient) == (stored, expected[0])
            assert reference.execute(
                "SELECT pgp_pub_decrypt(%s, %s)", (recovered, private), prepare=True
            ).fetchone() == (marker,)
        success = True
    finally:
        server.stop(test_failed=not success)
