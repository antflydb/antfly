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

## Supported SQL interfaces

The [PostgreSQL 18 pgcrypto reference](https://www.postgresql.org/docs/18/pgcrypto.html)
describes the function signatures. Antfly implements the following subset.

| Operation | Antfly behavior |
|---|---|
| Symmetric OpenPGP | `pgp_sym_encrypt` and `pgp_sym_decrypt` and their `_bytea` variants exchange integrity-protected AES messages. New messages use iterated, salted key derivation. ZIP and ZLIB are supported. |
| Recipient OpenPGP | `pgp_pub_encrypt` and `pgp_pub_encrypt_bytea` accept a trusted binary certificate with a supported RSA encryption subkey. Authenticate the certificate in the application. The recipient decrypts outside Antfly. This compatibility path uses classical cryptography. |
| Message handling | `armor`, `dearmor`, `pgp_armor_headers` and `pgp_key_id` convert or inspect messages. Header and key ID inspection alone cannot establish authenticity. |
| Hashes and MACs | `digest` and `hmac` accept text or binary data and return `bytea`. See [algorithm names](../../zig/pkg/antfly-embedded/src/sql/pgcrypto_hash.zig). |
| Random bytes | `gen_random_bytes(n)` returns 1 through 1,024 bytes per call. |
| Password compatibility | `crypt` and `gen_salt` support bcrypt costs 4 through 12 and SHA-256-crypt and SHA-512-crypt settings from 1,000 through 1,000,000 rounds. `crypt` also accepts existing MD5-crypt settings. |
| Raw ciphers | `encrypt`, `decrypt`, `encrypt_iv` and `decrypt_iv` support binary AES inputs with CBC, ECB and CFB modes. These operations lack message authentication. Reserve them for interoperability with existing values. |
| Provider mode | `fips_mode()` returns `false` for Antfly's built-in SQL implementation. The result says nothing about the TLS provider or the compliance status of a deployment. |

The [PostgreSQL binary string functions](https://www.postgresql.org/docs/18/functions-binarystring.html)
`sha224`, `sha256`, `sha384` and `sha512` take a single `bytea` argument
and return `bytea`. Use `digest(text, algorithm)` for text input.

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
