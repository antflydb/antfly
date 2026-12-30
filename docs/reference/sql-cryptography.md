# SQL value encryption and PostgreSQL compatibility

Use these functions when an application needs to store or exchange a
ciphertext value. The application supplies the passphrase or recipient.
Antfly evaluates the expression on the server, so the server sees the
arguments. Send values as bound parameters over a protected connection.
Keep passphrases out of SQL text, query examples and logs.

For automatic database protection, configure [storage encryption and
managed field access](../../zig/ENCRYPTION.md). The storage owner, backup
writer and managed column grants have separate keys and policies. Calling
a SQL function leaves those policies unchanged. A recipient of a copied
SQL ciphertext can keep that copy after a database grant is revoked.

## Exchange one value

For a text value, bind the text and passphrase as the first two parameters
of the first statement. Save the returned `bytea`. To read it, bind those
bytes and the original passphrase in the second statement.

```sql
SELECT pgp_sym_encrypt($1::text, $2::text,
                       'cipher-algo=aes256,s2k-digest-algo=sha256');
SELECT pgp_sym_decrypt($1::bytea, $2::text);
```

For arbitrary bytes use `pgp_sym_encrypt_bytea` and
`pgp_sym_decrypt_bytea`. Ciphertexts can differ for equal inputs.
Compare recovered values in interoperability tests.

### Choose the cipher for a passphrase

With the default `sess-key=0`, the passphrase-derived key encrypts
the value directly. An explicit `s2k-cipher-algo` takes precedence over
`cipher-algo` in either order. For example,
`cipher-algo=aes256,s2k-cipher-algo=aes128` encrypts the value with AES-128.

Adding `sess-key=1` to that example encrypts the value with a fresh
AES-256 session key and wraps that key with AES-128. If you omit
`s2k-cipher-algo`, `cipher-algo` selects the cipher for both roles.
These options apply to `pgp_sym_encrypt` and `pgp_sym_encrypt_bytea`.
The decrypt functions read the cipher identifiers from the message.

## Supported SQL interfaces

The [PostgreSQL 18 pgcrypto reference](https://www.postgresql.org/docs/18/pgcrypto.html)
describes the function signatures. Antfly implements the following subset.

| Operation | Antfly behavior |
|---|---|
| Symmetric OpenPGP | `pgp_sym_encrypt` and `pgp_sym_decrypt` and their `_bytea` variants exchange integrity-protected messages using AES-128 (default), AES-192 or AES-256. New messages use iterated, salted key derivation. ZIP and ZLIB are supported. |
| Recipient OpenPGP | `pgp_pub_encrypt` and `pgp_pub_encrypt_bytea` accept a trusted version 4 binary certificate with one RSA encryption subkey (3,072, 4,096, 6,144 or 8,192 bits, exponent 65,537). Authenticate the certificate in the application. The recipient decrypts outside Antfly. This compatibility path uses classical cryptography. |
| Message handling | `armor` wraps bytes in ASCII, optionally with paired arrays of header names and values. `dearmor` checks the CRC and returns `bytea`. `pgp_armor_headers` and `pgp_key_id` inspect metadata without authenticating the message. |
| Binary encodings | `encode(bytea, format)` and `decode(text, format)` convert between bytes and the `hex`, `base64` and `escape` formats. |
| Character sets | `convert_to(text, encoding)` returns `bytea`. `convert_from(bytea, encoding)` returns text. `convert(bytea, source, destination)` returns `bytea`. Supported names are `UTF8`, `LATIN1`, `LATIN2`, `LATIN5`, `LATIN9`, `WIN1250`, `WIN1251`, `WIN1252`, `WIN866`, `ISO_8859_5`, `KOI8R`, `KOI8U` and `SQL_ASCII`. |
| Hashes and MACs | `digest` and `hmac` accept text or binary data and return `bytea`. For `hmac`, bind the data and key with the same type. See [algorithm names](../../zig/pkg/antfly-embedded/src/sql/pgcrypto_hash.zig). |
| Random bytes | `gen_random_bytes(n)` returns 1 through 1,024 bytes per call. |
| Password compatibility | `crypt` and `gen_salt` support bcrypt costs 4 through 12 and SHA-256-crypt and SHA-512-crypt settings from 1,000 through 1,000,000 rounds. `crypt` also accepts existing MD5-crypt settings. |
| Raw ciphers | `encrypt`, `decrypt`, `encrypt_iv` and `decrypt_iv` support binary AES inputs with CBC, ECB and CFB modes. These operations lack message authentication. Reserve them for interoperability with existing values. |
| Provider mode | `fips_mode()` returns `false` for Antfly's built-in SQL implementation. The result says nothing about the TLS provider or the compliance status of a deployment. |

The [PostgreSQL binary string functions](https://www.postgresql.org/docs/18/functions-binarystring.html)
`sha224`, `sha256`, `sha384` and `sha512` take a single `bytea` argument
and return `bytea`. Use `digest(text, algorithm)` for text input.

Use `get_byte` and `set_byte` for zero-based byte offsets. For individual
bits, use `get_bit($1::bytea, $2::bigint)` and
`set_bit($1::bytea, $2::bigint, $3::integer)`. Bit zero is the low bit
of the first byte. `set_bit` returns a copy and accepts only 0 or 1.
`bit_count($1::bytea)` returns the number of set bits as `bigint`.
Cast the input to `bytea` to select the supported overload. PostgreSQL's
separate `bit` and `bit varying` types are unsupported.

Strict pgcrypto functions return NULL if any input is NULL. An explicit
NULL literal can let the planner skip the entire call. When a value comes
from a row or a parameter, another argument can still raise an error before
the function returns NULL. Use `CASE` to guard an expression that must
only run for non-NULL rows.

Call `pgp_armor_headers(text)` in the `FROM` clause. NULL input yields
zero rows. The function belongs to the extension, so qualifying it with
`pg_catalog` yields SQLSTATE `42883` (undefined function).

## Match the bytes before hashing

When an application hashes text in a specific encoding, use that same
encoding in SQL. For example, this query returns a hex digest of the
Windows-1252 bytes of a bound text value.

```sql
SELECT encode(digest(convert_to($1::text, 'WIN1252'), 'sha256'), 'hex');
```

The euro sign encodes as hex `80` in `WIN1252` and `a4` in `LATIN9`
(`ISO 8859-15`). `LATIN1` assigns `a4` to the currency sign (`¤`).
Encoding `€` in `LATIN1` or `¤` in `LATIN9` returns SQLSTATE `22P05`.
For Turkish text, `LATIN5` (`ISO 8859-9`) encodes `İ` as hex `dd` and `ı`
as `fd`. Use `pgp_sym_encrypt_bytea` to encrypt those bytes and
`convert_from(pgp_sym_decrypt_bytea($1, $2), 'LATIN5')` to recover the text.

For Central European text, `Ą` encodes as hex `a1` in `LATIN2`
(`ISO 8859-2`) and `a5` in `WIN1250` (`Windows-1250`). Byte `80` denotes
the euro sign in `WIN1250` and the U+0080 control in `LATIN2`. Keep
the encoding name with the ciphertext so that the reader can decode
the recovered bytes unambiguously.

To change encodings while keeping the result in `bytea`, bind the input
bytes to `$1`. With hex input `a1a9` (`ĄŠ`), this query returns `a58a`.

```sql
SELECT encode(convert($1::bytea, 'LATIN2', 'WIN1250'), 'hex');
```

Use `UTF8` on either side for Unicode conversion. The direct `LATIN2` and
`WIN1250` conversions follow PostgreSQL's byte mapping in both directions.
For example, byte `80` passes through unchanged even though its meaning
differs between the two encodings. A nonempty input with no direct
converter, such as `LATIN1` to `WIN1252`, returns SQLSTATE `42883`.

PostgreSQL supports direct conversions between `WIN1251`, `WIN866`,
`ISO_8859_5` and `KOI8R`. These mappings can lose information. For example,
`ґ` (hex `b4` in `WIN1251`) converts to `ad` in `WIN866`, which converts
back to `ed` (`н`). To preserve a digest or MAC, keep the original bytes.
To preserve text, convert through `UTF8` so an unrepresentable character
raises `22P05`. Use `UTF8` for conversions between `KOI8U` and these pages.

`convert` preserves bytes when the encodings match or either side is
`SQL_ASCII`. Pairing `SQL_ASCII` with `UTF8` still requires valid UTF-8,
as does using `SQL_ASCII` with `convert_from` or `convert_to`. A zero byte
or malformed UTF-8 returns `22021`. An unmappable character returns
`22P05`. Both encoding names must be valid even for empty input.
For arbitrary binary values, use `bytea` without character conversion.

## Importing an encrypted value into a managed column

An application with write permission can supply an ASCII-armored OpenPGP
packet and its password as parameters. This exact-key update decrypts
the packet and stores the resulting bytes under the column policy.

```sql
UPDATE column_records
SET notes = pgp_sym_decrypt_bytea(dearmor($1::text), $2::text)
WHERE _id = $3;
```

Use `pgp_sym_decrypt` for a text message. The SQL server sees the password
and plaintext. Bind parameters over a protected connection and keep them
out of logs. Write permission alone cannot read an existing protected
value. Supply every argument, including any options, as a constant or
bound input. Randomized encryption calls are excluded from replayable
assignments. If authentication fails, the stored value stays unchanged.

## Joining on protected columns

A prepared join needs permission to read the columns in its condition
even if it returns only public IDs. For example, this query compares two
digests of protected `bytea` values.

```sql
SELECT r._id, l._id
FROM range_records AS r
JOIN range_labels AS l ON sha256(r.notes) = digest(l.notes, 'sha256');
```

Qualify each column in a computed equality. Each expression must refer
to one side of the join, and the two expressions must refer to different
sides. Antfly checks both sets of grants again on execution. Withdrawing
access to either input blocks the prepared query. The same rule applies
when one table uses ordinary storage.

Use a direct equality when the goal is to compare the values themselves.
Applying a hash still requires access to the values. Repeated values also
produce repeated digests.

For a lookup by a public text key, keep the equalities explicit. A bound
on an ordinary table can then restrict both managed inputs in a chain
of inner joins.

```sql
SELECT n.score, r.notes, l.notes
FROM range_native AS n
JOIN range_records AS r ON n.id = r._id
JOIN range_labels AS l ON r._id = l._id
WHERE n.id = $1;
```

Each managed input still needs its own grants, even if the key matches
no rows. The planner only passes a bound along direct public equalities.
It keeps private and computed keys, row filters and security barriers
out of this optimization.

## Limits and verification

SQL execution enforces input, output and work limits. A program-limit
error can occur before a large value has been processed. The server
checks managed-column access separately, including hidden predicates and
join keys. Ordinary SQL function availability does not grant access to
a protected column or add a function to a managed execution plan.

The [wire tests](../../zig/e2e/antfly/test_pgcrypto.py) compare prepared
statements against a disposable PostgreSQL instance. See the
[OpenPGP format details and test record](../../zig/ENCRYPTION.md#postgresql-compatibility)
for supported packet types, key widths, algorithm options and earlier
reader behavior.
