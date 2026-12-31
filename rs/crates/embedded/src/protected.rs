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

//! Grant-scoped access to named directory tables. The root owns the
//! authority. Table references carry neither credentials nor child handles.

use crate::ffi::{borrow_slice as slice, check, path_to_bytes, with_sensitive_buffer};
use crate::{Database, Error, Result, WriteIntent};
use antfly_embedded_sys::{self as sys, antfly_buffer, antfly_db, antfly_error_code, antfly_slice};
use std::path::Path;

/// Reference to a protected table. Each operation checks the current
/// authority on the parent database. Closing the database invalidates it.
pub struct ProtectedTable<'a> {
    db: &'a Database,
    name: &'a str,
}

impl Database {
    /// Install a trusted authority once per directory handle. The native
    /// owner copies the configuration. Keep the secret out of request JSON.
    pub fn configure_protected_tables(
        &self,
        options_json: &[u8],
        signing_secret: &[u8],
    ) -> Result<()> {
        self.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_set_protected_table_authority(
                    h,
                    slice(options_json),
                    slice(signing_secret),
                )
            })
        })
    }

    /// Publish monotonic revisions before serving new requests after revocation.
    pub fn set_protected_table_revisions(
        &self,
        auth_revision: u64,
        catalog_epoch: u64,
    ) -> Result<()> {
        self.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_set_protected_table_revisions(h, auth_revision, catalog_epoch)
            })
        })
    }

    /// Reference a table by name. Use [ProtectedTable::policy_json] to read
    /// the authenticated enrollment before requesting a grant from the issuer.
    pub fn protected_table<'a>(&'a self, name: &'a str) -> ProtectedTable<'a> {
        ProtectedTable { db: self, name }
    }

    /// List unpublished plaintext migrations, including copies awaiting keys.
    pub fn pending_protected_migrations_json(&self, secret: &[u8]) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_pending_migrations(h, slice(secret), out)
        })
    }
}

impl ProtectedTable<'_> {
    fn name(&self) -> antfly_slice {
        slice(self.name.as_bytes())
    }

    /// Read the table's enrolled policy and schema.
    pub fn policy_json(&self) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_table_policy(h, self.name(), out)
        })
    }

    /// Put a complete document with empty private bytes, or public row JSON
    /// and the private column value or AFPC1 frame for a relational table.
    pub fn put(&self, proof: &[u8], key: &str, json: &[u8], private: &[u8]) -> Result<()> {
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_put(
                    h,
                    self.name(),
                    slice(proof),
                    slice(key.as_bytes()),
                    slice(json),
                    slice(private),
                )
            })
        })
    }

    /// Borrow JSON and private bytes for the duration of the callback.
    /// Both native buffers are erased even if the callback panics. Release
    /// the handle lease first so the callback can re-enter the database.
    pub fn with_row<T>(
        &self,
        proof: &[u8],
        key: &str,
        decrypt: bool,
        consume: impl FnOnce(&[u8], &[u8]) -> T,
    ) -> Result<T> {
        let mut row = antfly_buffer::default();
        let mut cells = antfly_buffer::default();
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_get(
                    h,
                    self.name(),
                    slice(proof),
                    slice(key.as_bytes()),
                    decrypt,
                    &mut row,
                    &mut cells,
                )
            })
        })?;
        Ok(unsafe {
            with_sensitive_buffer(row, |json| {
                with_sensitive_buffer(cells, |private| consume(json, private))
            })
        })
    }

    /// Return caller-owned copies. Prefer [Self::with_row] to limit plaintext lifetime.
    pub fn get(&self, proof: &[u8], key: &str, decrypt: bool) -> Result<(Vec<u8>, Vec<u8>)> {
        self.with_row(proof, key, decrypt, |json, private| {
            (json.to_vec(), private.to_vec())
        })
    }

    /// Delete a row under a signed write proof.
    pub fn delete(&self, proof: &[u8], key: &str) -> Result<()> {
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_delete(h, self.name(), slice(proof), slice(key.as_bytes()))
            })
        })
    }

    /// Atomically mutate distinct document keys. Only descriptors are
    /// allocated here. The synchronous native call borrows the payloads.
    pub fn batch(&self, proof: &[u8], writes: &[WriteIntent]) -> Result<()> {
        if writes.is_empty() || writes.len() > 1024 {
            return Err(Error::InvalidArgument);
        }
        let mut remaining = 16usize << 20;
        let mut intents = Vec::with_capacity(writes.len());
        for w in writes {
            if w.value.len() > 256 << 10 || (w.delete && !w.value.is_empty()) {
                return Err(Error::InvalidArgument);
            }
            remaining = remaining
                .checked_sub(w.key.len())
                .and_then(|n| n.checked_sub(w.value.len()))
                .ok_or(Error::InvalidArgument)?;
            intents.push(sys::antfly_write_intent {
                key: slice(&w.key),
                value: slice(&w.value),
                is_delete: w.delete,
            });
        }
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_document_batch(
                    h,
                    self.name(),
                    slice(proof),
                    intents.as_ptr(),
                    intents.len(),
                )
            })
        })
    }

    /// Apply scalar transforms with an optional version precondition.
    pub fn patch(
        &self,
        proof: &[u8],
        key: &str,
        operations_json: &[u8],
        expected_version: Option<u64>,
    ) -> Result<()> {
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_document_patch(
                    h,
                    self.name(),
                    slice(proof),
                    slice(key.as_bytes()),
                    slice(operations_json),
                    expected_version
                        .as_ref()
                        .map_or(std::ptr::null(), std::ptr::from_ref),
                )
            })
        })
    }

    /// Read document JSON and the version for a conditional patch together.
    pub fn get_versioned(&self, proof: &[u8], key: &str, decrypt: bool) -> Result<(Vec<u8>, u64)> {
        let mut version = 0;
        let json = self.sensitive(
            |h, out| unsafe {
                sys::antfly_db_protected_document_get_versioned(
                    h,
                    self.name(),
                    slice(proof),
                    slice(key.as_bytes()),
                    decrypt,
                    &mut version,
                    out,
                )
            },
            <[u8]>::to_vec,
        )?;
        Ok((json, version))
    }

    fn sensitive<T>(
        &self,
        read: impl FnOnce(*mut antfly_db, *mut antfly_buffer) -> antfly_error_code,
        consume: impl FnOnce(&[u8]) -> T,
    ) -> Result<T> {
        let mut out = antfly_buffer::default();
        self.db.with_handle(|h| check(read(h, &mut out)))?;
        Ok(unsafe { with_sensitive_buffer(out, consume) })
    }

    /// Select public columns only. Empty parameters denote an empty JSON array.
    pub fn select_json(&self, proof: &[u8], sql: &str, params: &[u8]) -> Result<Vec<u8>> {
        self.sensitive(
            |h, out| unsafe {
                sys::antfly_db_protected_select_json(
                    h,
                    self.name(),
                    slice(proof),
                    slice(sql.as_bytes()),
                    parameters(params),
                    out,
                )
            },
            <[u8]>::to_vec,
        )
    }

    /// Explicitly enable granted private columns in projections and predicates.
    /// The native result is erased when the callback exits.
    pub fn with_decrypted_selection<T>(
        &self,
        proof: &[u8],
        sql: &str,
        params: &[u8],
        consume: impl FnOnce(&[u8]) -> T,
    ) -> Result<T> {
        self.sensitive(
            |h, out| unsafe {
                sys::antfly_db_protected_select_decrypted_json(
                    h,
                    self.name(),
                    slice(proof),
                    slice(sql.as_bytes()),
                    parameters(params),
                    out,
                )
            },
            consume,
        )
    }

    /// Return an owned plaintext result. Bytea values use PostgreSQL hex text.
    pub fn select_decrypted_json(&self, proof: &[u8], sql: &str, params: &[u8]) -> Result<Vec<u8>> {
        self.with_decrypted_selection(proof, sql, params, <[u8]>::to_vec)
    }

    /// Verify and describe the active file and field key dependencies.
    pub fn key_dependencies_json(&self, secret: &[u8]) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_key_dependencies(h, self.name(), slice(secret), out)
        })
    }

    /// Authenticate a retained generation and report its file and field key
    /// descriptors in the same format as [`Self::key_dependencies_json`].
    /// Pass the version from [`Self::file_inventory_json`] or an empty suffix
    /// for the original generation. Both historical keys must be available.
    pub fn retired_key_dependencies_json(&self, secret: &[u8], suffix: &str) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_retired_key_dependencies(
                h,
                self.name(),
                slice(secret),
                slice(suffix.as_bytes()),
                out,
            )
        })
    }

    /// Reconcile the writer's recorded generations with files on disk.
    pub fn file_inventory_json(&self, secret: &[u8]) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_inventory_files(h, self.name(), slice(secret), out)
        })
    }

    /// Verify a predecessor with its historical keys. Empty suffix selects the original.
    pub fn verify_retired_file(&self, secret: &[u8], suffix: &str) -> Result<()> {
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_verify_retired_file(
                    h,
                    self.name(),
                    slice(secret),
                    slice(suffix.as_bytes()),
                )
            })
        })
    }

    /// Reclaim an idle predecessor pinned by its raw 32-byte envelope digest.
    /// Only cancelled rewraps accept an empty digest.
    pub fn reclaim_retired_file_json(
        &self,
        secret: &[u8],
        suffix: &str,
        digest: &[u8],
    ) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_reclaim_retired_file(
                h,
                self.name(),
                slice(secret),
                slice(suffix.as_bytes()),
                slice(digest),
                out,
            )
        })
    }

    /// Bound a retained file operation with a positive `u32` `timeout_ms`.
    /// Pass the inventory `version` as 32 lowercase hex digits or JSON `null`
    /// for the original file. Each `action` has its own JSON response.
    ///
    /// - `verify` returns `true` on successful authentication.
    /// - `dependencies` returns the historical key dependency report.
    /// - `reclaim` returns whether the file was removed. Pass the approved
    ///   64-digit lowercase hex `envelope_sha256` only for this action.
    ///   Omit the digest only for a cancelled rewrap.
    pub fn retired_file_json(&self, secret: &[u8], request: &[u8]) -> Result<Vec<u8>> {
        if request.is_empty() {
            return Err(Error::InvalidArgument);
        }
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_retired_file(
                h,
                self.name(),
                slice(secret),
                slice(request),
                out,
            )
        })
    }

    /// Change a wrapping key with `scope` (`file` or `field`) and `key_id`.
    /// Optional `timeout_ms` is a positive `u32` checked at safe boundaries.
    ///
    /// For a staged file rewrap, keep a fresh nonzero 32-digit lowercase hex
    /// `operation_id` and the same `key_id` across retries. Set `stage_only`
    /// to true to prepare the file. Read `file_rewrap` from [`Self::policy_json`]
    /// and pin its `successor.version` and `verified_envelope_sha256` as lowercase
    /// hex in `verified_successor.version` and `verified_successor.file_envelope_sha256`.
    /// Keep `stage_only` to recheck that exact file or omit it to publish.
    /// Optional `max_file_bytes` bounds each staged copy, check or publication.
    /// To cancel before publication, pass `cancel=true` with the same IDs and
    /// omit `stage_only`, `verified_successor` and `max_file_bytes`.
    pub fn rewrap_key_json(&self, secret: &[u8], request: &[u8]) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_rewrap_key(h, self.name(), slice(secret), slice(request), out)
        })
    }

    /// Advance a bounded field rekey with stable operation and source IDs.
    /// For retryable staging, set `stage_only` and `after_rows` (zero initially,
    /// then the last acknowledged `rows_copied`). Retry with unchanged `max_rows`
    /// and `after_rows`. Once `staged_file_id` appears, omit `after_rows` and
    /// pass that ID and `rows_copied` in `verified_successor`.
    /// Keep `stage_only` for verification or omit it to publish.
    /// `copy_limits` accepts the per-call budgets of [`Self::stage_plaintext_page_json`].
    /// Cancellation accepts only `timeout_ms`. Retry deferred cleanup with the
    /// same operation ID.
    pub fn rekey_field_json(&self, secret: &[u8], request: &[u8]) -> Result<Vec<u8>> {
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_rekey_field(h, self.name(), slice(secret), slice(request), out)
        })
    }

    /// Prepare a verified copy of a detached plaintext Lite file or .afb archive.
    pub fn stage_plaintext_json(
        &self,
        secret: &[u8],
        schema: &[u8],
        path: impl AsRef<Path>,
        pin: &str,
    ) -> Result<Vec<u8>> {
        self.copy_plaintext(secret, schema, path.as_ref(), pin, true)
    }

    /// Stage one page using a fresh nonzero 32-digit lowercase hex `operation_id`
    /// per import, `max_rows` from 1 to 256 and `after_rows` from the previous
    /// receipt's `rows` (zero initially). Repeat a window after a lost reply.
    /// Optional `copy_limits` accepts `timeout_ms` (1..=4294967295) and
    /// `max_batch_bytes` (1..=2097152 pending key and ciphertext bytes).
    /// Both can change on retry without changing the operation or window.
    /// Wait for `verified=true` before using [`Self::finish_plaintext_json`].
    pub fn stage_plaintext_page_json(
        &self,
        secret: &[u8],
        schema: &[u8],
        path: impl AsRef<Path>,
        pin: &str,
        window: &[u8],
    ) -> Result<Vec<u8>> {
        let path = path_to_bytes(path.as_ref());
        if window.is_empty() || path.contains(&0) {
            return Err(Error::InvalidArgument);
        }
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_stage_plaintext_page(
                h,
                self.name(),
                slice(secret),
                slice(schema),
                slice(&path),
                slice(pin.as_bytes()),
                slice(window),
                out,
            )
        })
    }

    /// Verify or publish a previously verified reservation without reopening
    /// the source. Supply the original schema and copy `table_id`, `file_id`,
    /// `stage_id`, `operation_id` (null for an unpaged import), `source_sha256`,
    /// `file_sha256` and `rows` from [`Database::pending_protected_migrations_json`].
    /// Set `publish` to false to check the reservation or true to publish it.
    /// Optional `timeout_ms` bounds work before atomic publication begins.
    /// The result has the same JSON shape as [`Self::stage_plaintext_json`].
    pub fn finish_plaintext_json(
        &self,
        secret: &[u8],
        schema: &[u8],
        request: &[u8],
    ) -> Result<Vec<u8>> {
        if request.is_empty() {
            return Err(Error::InvalidArgument);
        }
        self.db.read_buffer(|h, out| unsafe {
            sys::antfly_db_protected_finish_plaintext(
                h,
                self.name(),
                slice(secret),
                slice(schema),
                slice(request),
                out,
            )
        })
    }

    /// Publish a migration using the original schema, path and SHA-256 hex pin.
    /// Finish any bounded copy with `stage_plaintext_page_json` first.
    pub fn migrate_plaintext_json(
        &self,
        secret: &[u8],
        schema: &[u8],
        path: impl AsRef<Path>,
        pin: &str,
    ) -> Result<Vec<u8>> {
        self.copy_plaintext(secret, schema, path.as_ref(), pin, false)
    }

    fn copy_plaintext(
        &self,
        secret: &[u8],
        schema: &[u8],
        path: &Path,
        pin: &str,
        stage: bool,
    ) -> Result<Vec<u8>> {
        let path = path_to_bytes(path);
        if path.contains(&0) {
            return Err(Error::InvalidArgument);
        }
        let copy = if stage {
            sys::antfly_db_protected_stage_plaintext
        } else {
            sys::antfly_db_protected_migrate_plaintext
        };
        self.db.read_buffer(|h, out| unsafe {
            copy(
                h,
                self.name(),
                slice(secret),
                slice(schema),
                slice(&path),
                slice(pin.as_bytes()),
                out,
            )
        })
    }

    /// Cancel an incomplete copy by candidate file ID before verification.
    pub fn cancel_plaintext_copy(&self, secret: &[u8], file_id: &str) -> Result<()> {
        self.db.with_handle(|h| {
            check(unsafe {
                sys::antfly_db_protected_cancel_plaintext_copy(
                    h,
                    self.name(),
                    slice(secret),
                    slice(file_id.as_bytes()),
                )
            })
        })
    }
}

fn parameters(bytes: &[u8]) -> antfly_slice {
    slice(if bytes.is_empty() { b"[]" } else { bytes })
}

#[cfg(feature = "serde")]
mod columns;
#[cfg(feature = "serde")]
pub use columns::ProtectedRow;
