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

//! The embedded Antfly database handle and its core operations.

use std::path::Path;

use antfly_embedded_sys::{self as sys, antfly_buffer, antfly_db, antfly_error_code, antfly_slice};

use crate::error::{Error, Result};
use crate::ffi::{
    HandleGate, borrow_slice, check, check_outcome, path_has_suffix, path_to_bytes,
    path_to_cstring, take_buffer, with_sensitive_buffer,
};
use crate::options::{GraphDirection, OpenOptions, WriteIntent};

/// The resolved outcome of a write that failed with
/// [`Error::OutcomeUnknown`]; see [`Database::outcome_receipt_status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeReceiptStatus {
    /// The uncertain write applied.
    Applied,
    /// The uncertain write did not apply.
    NotApplied,
}

/// The Antfly C ABI version this binding expects.
pub const SUPPORTED_ABI_VERSION: u32 = 3;

/// The only threading mode libantfly provides: any thread may call any
/// method on a [`Database`] concurrently. See [`threading_mode`].
pub const THREADING_SERIALIZED: u32 = sys::ANTFLY_THREADING_SERIALIZED;

/// Minimum stack, in bytes, for any thread that calls into a [`Database`].
/// Rust's default for spawned threads is 2 MiB, which is not enough; spawn
/// callers with `std::thread::Builder::new().stack_size(MIN_THREAD_STACK_SIZE)`
/// (and size async runtimes' blocking pools the same way).
pub const MIN_THREAD_STACK_SIZE: usize = sys::ANTFLY_MIN_THREAD_STACK_SIZE;

fn archive_pin(source_sha256: &str) -> Result<&[u8]> {
    if source_sha256.len() != 64 || !source_sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::InvalidArgument);
    }
    Ok(source_sha256.as_bytes())
}

/// Reports the loaded libantfly threading contract, like
/// `sqlite3_threadsafe()`.
pub fn threading_mode() -> u32 {
    unsafe { sys::antfly_threading_mode() }
}

/// Returns the loaded Antfly C ABI version.
pub fn abi_version() -> u32 {
    unsafe { sys::antfly_abi_version() }
}

/// Returns the loaded C ABI size of `antfly_open_options`.
pub fn open_options_size() -> u32 {
    unsafe { sys::antfly_open_options_size() }
}

fn compiled_open_options_size() -> u32 {
    std::mem::size_of::<sys::antfly_open_options>() as u32
}

/// Verifies that the loaded C library matches the header this binding was
/// compiled against. Every open function calls this first, like the Go
/// binding. A mismatch is reported as [`Error::Internal`]: it indicates a
/// build/deployment inconsistency (a `libantfly` built for a different ABI
/// generation), not a normal operational failure.
pub fn validate_abi() -> Result<()> {
    if abi_version() != SUPPORTED_ABI_VERSION {
        return Err(Error::Internal);
    }
    if open_options_size() != compiled_open_options_size() {
        return Err(Error::Internal);
    }
    Ok(())
}

/// An embedded Antfly database handle.
///
/// `Database` is safe for concurrent use from multiple threads, like
/// `*sql.DB` in the Go binding: libantfly runs in serialized threading mode
/// (see [`threading_mode`]). Lite calls queue on the connection and coordinate
/// with other connections to the same file. Streaming SQL readers keep their
/// pinned snapshots while other connections publish changes. Schema or index
/// changes wait for in-flight calls. [`Database::close`] (and
/// [`Drop`]) wait for in-flight calls to finish; calls made after close
/// return [`Error::InvalidArgument`].
pub struct Database {
    // See `HandleGate`: a writer-preferring reader/writer gate, not
    // `std::sync::RwLock`, so a steady stream of reads cannot starve
    // `close`. The actual write-vs-write serialization for concurrent
    // mutations happens inside libantfly itself, not in this gate.
    gate: HandleGate<antfly_db>,
}

// SAFETY: libantfly's only threading mode is "serialized" (see
// `antfly_threading_mode`, `ANTFLY_THREADING_SERIALIZED`, and
// zig/CAPI.md "Thread Safety"): any thread may call any exported function on
// any handle concurrently. Lite calls queue on their connection; managed
// owners coordinate reads, writes, and admin calls inside the engine.
// `HandleGate` above coordinates Rust close with in-flight calls; nothing
// about `*mut antfly_db` here is thread-affine.
unsafe impl Send for Database {}
unsafe impl Sync for Database {}

/// A document handle borrowing a table's owning database.
pub struct Table<'db> {
    database: Database,
    _owner: &'db Database,
}
impl std::ops::Deref for Table<'_> {
    type Target = Database;
    fn deref(&self) -> &Database {
        &self.database
    }
}

impl Database {
    fn from_handle(handle: *mut antfly_db) -> Database {
        Database {
            gate: HandleGate::new(handle),
        }
    }

    /// Opens a table-scoped document, schema, index, and enrichment handle.
    /// Close it before dropping the table. Closing the owner invalidates it.
    pub fn open_table(&self, name: &str) -> Result<Table<'_>> {
        self.with_handle(|handle| {
            let mut table = std::ptr::null_mut();
            check(unsafe {
                sys::antfly_db_open_table(handle, borrow_slice(name.as_bytes()), &mut table)
            })?;
            Ok(Table {
                database: Self::from_handle(table),
                _owner: self,
            })
        })
    }

    /// Runs `f` with the live handle, or returns [`Error::InvalidArgument`]
    /// if the database has already been closed. See [`HandleGate`].
    pub(crate) fn with_handle<T>(&self, f: impl FnOnce(*mut antfly_db) -> Result<T>) -> Result<T> {
        self.gate.with_handle(f)
    }

    pub(crate) fn read_buffer(
        &self,
        f: impl FnOnce(*mut antfly_db, *mut antfly_buffer) -> antfly_error_code,
    ) -> Result<Vec<u8>> {
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            check(f(handle, &mut out))?;
            Ok(unsafe { take_buffer(out) })
        })
    }

    pub(crate) fn with_input(
        &self,
        input: &[u8],
        f: impl FnOnce(*mut antfly_db, antfly_slice) -> antfly_error_code,
    ) -> Result<()> {
        self.with_handle(|handle| check(f(handle, borrow_slice(input))))
    }

    pub(crate) fn with_input_output(
        &self,
        input: &[u8],
        f: impl FnOnce(*mut antfly_db, antfly_slice, *mut antfly_buffer) -> antfly_error_code,
    ) -> Result<Vec<u8>> {
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            check(f(handle, borrow_slice(input), &mut out))?;
            Ok(unsafe { take_buffer(out) })
        })
    }

    fn graph_lookup(
        &self,
        index_name: &str,
        key: &str,
        edge_type: &str,
        direction: u8,
        f: impl FnOnce(
            *mut antfly_db,
            antfly_slice,
            antfly_slice,
            antfly_slice,
            u8,
            *mut antfly_buffer,
        ) -> antfly_error_code,
    ) -> Result<Vec<u8>> {
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            check(f(
                handle,
                borrow_slice(index_name.as_bytes()),
                borrow_slice(key.as_bytes()),
                borrow_slice(edge_type.as_bytes()),
                direction,
                &mut out,
            ))?;
            Ok(unsafe { take_buffer(out) })
        })
    }

    // -- Open / create ---------------------------------------------------

    /// Opens a Lite file or directory database using explicit options.
    pub fn open(path: impl AsRef<Path>, options: &OpenOptions) -> Result<Database> {
        Self::open_with(path.as_ref(), options, false)
    }

    /// Creates a new Antfly Lite database using explicit options.
    pub fn create(path: impl AsRef<Path>, options: &OpenOptions) -> Result<Database> {
        Self::open_with(path.as_ref(), options, true)
    }

    /// Opens an existing native Antfly Lite database file for writing
    /// (writer mode, native profile, no other options).
    pub fn open_default(path: impl AsRef<Path>) -> Result<Database> {
        Self::open(path, &OpenOptions::default())
    }

    /// Creates a new native Antfly Lite database file for writing (writer
    /// mode, native profile, no other options).
    pub fn create_default(path: impl AsRef<Path>) -> Result<Database> {
        Self::create(path, &OpenOptions::default())
    }

    /// Opens an existing Antfly Lite database file read-only.
    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Database> {
        Self::open(
            path,
            &OpenOptions {
                mode: crate::options::OpenMode::Readonly,
                ..Default::default()
            },
        )
    }

    /// Opens enough of an Antfly Lite database to read status.
    pub fn open_status_only(path: impl AsRef<Path>) -> Result<Database> {
        Self::open(
            path,
            &OpenOptions {
                mode: crate::options::OpenMode::StatusOnly,
                ..Default::default()
            },
        )
    }

    /// Opens an existing Antfly Lite database in hosted/manual maintenance
    /// mode. In this profile callers drive pending work explicitly with
    /// [`Database::run_until_idle`].
    pub fn open_hosted(path: impl AsRef<Path>) -> Result<Database> {
        validate_abi()?;
        let c_path = path_to_cstring(path.as_ref())?;
        let mut handle: *mut antfly_db = std::ptr::null_mut();
        check(unsafe { sys::antfly_lite_open_hosted(c_path.as_ptr(), &mut handle) })?;
        Ok(Database::from_handle(handle))
    }

    /// Creates a new Antfly Lite database in hosted/manual maintenance
    /// mode. In this profile callers drive pending work explicitly with
    /// [`Database::run_until_idle`].
    pub fn create_hosted(path: impl AsRef<Path>) -> Result<Database> {
        validate_abi()?;
        let c_path = path_to_cstring(path.as_ref())?;
        let mut handle: *mut antfly_db = std::ptr::null_mut();
        check(unsafe { sys::antfly_lite_create_hosted(c_path.as_ptr(), &mut handle) })?;
        Ok(Database::from_handle(handle))
    }

    fn open_with(path: &Path, options: &OpenOptions, create: bool) -> Result<Database> {
        validate_abi()?;
        let c_path = path_to_cstring(path)?;

        let mut c_opts: sys::antfly_open_options = unsafe { std::mem::zeroed() };
        check(unsafe { sys::antfly_open_options_init(&mut c_opts) })?;

        c_opts.storage_kind = options.storage.as_u32();
        c_opts.open_mode = options.mode.as_u32();
        c_opts.profile = options.profile.as_u32();
        c_opts.map_size = options.map_size;
        if options.no_sync {
            c_opts.flags |= sys::ANTFLY_OPEN_FLAG_NO_SYNC;
        }
        if options.remote_provider_configured {
            c_opts.flags |= sys::ANTFLY_OPEN_FLAG_REMOTE_PROVIDER_CONFIGURED;
        }
        if options.local_runtime_configured {
            c_opts.flags |= sys::ANTFLY_OPEN_FLAG_LOCAL_RUNTIME_CONFIGURED;
        }
        if options.generated_enrichment_replay {
            c_opts.flags |= sys::ANTFLY_OPEN_FLAG_GENERATED_ENRICHMENT_REPLAY;
        }
        c_opts.inference_host_budget_mb = options.host_budget_mb;
        c_opts.inference_backend_budget_mb = options.backend_budget_mb;
        c_opts.inference_combined_budget_mb = options.combined_budget_mb;
        c_opts.inference_kv_budget_mb = options.kv_budget_mb;
        c_opts.inference_scratch_budget_mb = options.scratch_budget_mb;
        c_opts.inference_process_memory_budget_mb = options.process_memory_budget_mb;
        c_opts.busy_timeout_ms = options.busy_timeout_ms();
        let models_dir_bytes = options.models_dir.as_deref().map(path_to_bytes);
        if let Some(bytes) = &models_dir_bytes {
            c_opts.models_dir = borrow_slice(bytes);
        }

        if let Some(ttl) = &options.ttl_cleanup {
            c_opts.flags |= sys::ANTFLY_OPEN_FLAG_TTL_CLEANUP;
            c_opts.ttl_cleanup_enabled = ttl.enabled;
            c_opts.ttl_cleanup_lease_owned = ttl.lease_owned;
            c_opts.ttl_cleanup_lease_ttl_ms = ttl.lease_ttl_ms;
            c_opts.ttl_cleanup_interval_ms = ttl.interval_ms;
            c_opts.ttl_cleanup_batch_size = ttl.batch_size;
            c_opts.ttl_cleanup_grace_period_ns = ttl.grace_period_ns;
            // `ttl.owner_id` outlives this call (borrowed from `options`,
            // which the caller keeps alive for the duration of `open_with`).
            c_opts.ttl_cleanup_owner_id = borrow_slice(ttl.owner_id.as_bytes());
        }

        let mut handle: *mut antfly_db = std::ptr::null_mut();
        let code = if let Some(directory) = &options.directory_keyring {
            if create
                || options.storage != crate::Storage::Directory
                || options.file_keyring.is_some()
            {
                return Err(Error::InvalidArgument);
            }
            let ring = path_to_cstring(&directory.path)?;
            let owner = std::ffi::CString::new(directory.owner.as_bytes())
                .map_err(|_| Error::InvalidArgument)?;
            unsafe {
                sys::antfly_db_open_with_keyring(
                    c_path.as_ptr(),
                    owner.as_ptr(),
                    ring.as_ptr(),
                    &c_opts,
                    &mut handle,
                )
            }
        } else if let Some(keyring) = &options.file_keyring {
            let ring = path_to_cstring(keyring)?;
            let open = if create {
                sys::antfly_lite_create_with_keyring
            } else {
                sys::antfly_lite_open_with_keyring
            };
            unsafe { open(c_path.as_ptr(), ring.as_ptr(), &c_opts, &mut handle) }
        } else if create {
            unsafe { sys::antfly_db_create_with_options(c_path.as_ptr(), &c_opts, &mut handle) }
        } else {
            unsafe { sys::antfly_db_open_with_options(c_path.as_ptr(), &c_opts, &mut handle) }
        };
        check(code)?;
        Ok(Database::from_handle(handle))
    }

    // -- Close ------------------------------------------------------------

    /// Releases the embedded database handle, waiting for in-flight calls
    /// on other threads to finish first. Idempotent and safe to call
    /// concurrently with itself or from several threads at once (matching
    /// `antfly_db_close`'s contract), including through a shared
    /// `Arc<Database>` -- calls made after (or racing) `close` return
    /// [`Error::InvalidArgument`] rather than touching a freed handle.
    ///
    /// Takes `&self`, not `self`, specifically so it can be called on a
    /// `Database` shared across threads (e.g. `Arc<Database>`) without every
    /// other clone having to be dropped first; [`Drop`] still closes
    /// automatically once the last owner goes out of scope, for callers who
    /// never need to close early.
    pub fn close(&self) -> Result<()> {
        self.close_inner();
        Ok(())
    }

    fn close_inner(&self) {
        self.gate
            .close(|handle| unsafe { sys::antfly_db_close(handle) });
    }

    // -- Status / maintenance JSON -----------------------------------------

    pub fn status_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_status_json(h, out) })
    }

    pub fn capabilities_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_capabilities_json(h, out) })
    }

    pub fn replay_generated_enrichments_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe {
            sys::antfly_db_replay_generated_enrichments_json(h, out)
        })
    }

    /// Returns a portable Antfly backup archive (`.afb`) of this database,
    /// which restores or imports into either storage kind.
    pub fn backup(&self) -> Result<Vec<u8>> {
        self.with_backup(None, |data| Ok(data.to_vec()))
    }

    /// Export with optional {"tables":[...]} scope; default is always included.
    /// Full backups fail closed if any table is unavailable.
    pub fn backup_json(&self, options: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_backup(Some(options.as_ref()), |data| Ok(data.to_vec()))
    }

    fn with_backup<T>(
        &self,
        options: Option<&[u8]>,
        consume: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<T> {
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            let code = unsafe {
                match options {
                    Some(scope) => {
                        sys::antfly_db_backup_json(handle, borrow_slice(scope), &mut out)
                    }
                    None => sys::antfly_db_backup(handle, &mut out),
                }
            };
            check(code)?;
            // The in-memory archive is plaintext even for an encrypted source.
            unsafe { with_sensitive_buffer(out, consume) }
        })
    }

    /// Stream a database backup into a new .afe file. Empty options select all tables.
    pub fn backup_encrypted_file(
        &self,
        path: impl AsRef<Path>,
        keyring: impl AsRef<Path>,
        options: impl AsRef<[u8]>,
    ) -> Result<()> {
        let path = path_to_cstring(path.as_ref())?;
        let keyring = path_to_cstring(keyring.as_ref())?;
        self.with_input(options.as_ref(), |handle, options| unsafe {
            sys::antfly_db_backup_encrypted_file(handle, path.as_ptr(), keyring.as_ptr(), options)
        })
    }

    /// Stream into an unpublished generation of the empty database. Pass an empty string for streaming-only restore. Older libraries require protected plaintext scratch.
    pub fn import_encrypted_file(
        &self,
        path: impl AsRef<Path>,
        keyring: impl AsRef<Path>,
        staging_dir: impl AsRef<Path>,
    ) -> Result<()> {
        let path = path_to_cstring(path.as_ref())?;
        let keyring = path_to_cstring(keyring.as_ref())?;
        let stage = path_to_cstring(staging_dir.as_ref())?;
        self.with_handle(|handle| {
            check(unsafe {
                sys::antfly_db_import_encrypted_file(
                    handle,
                    path.as_ptr(),
                    keyring.as_ptr(),
                    stage.as_ptr(),
                )
            })
        })
    }

    /// Import only the selected encrypted generation into this empty database.
    ///
    /// Supply the trusted SHA-256 of the complete .afe file as 64 hexadecimal
    /// characters. Rewrapping changes this digest. Requires a native library
    /// exporting `antfly_db_import_encrypted_file_pinned`.
    pub fn import_encrypted_file_pinned(
        &self,
        path: impl AsRef<Path>,
        keyring: impl AsRef<Path>,
        staging_dir: impl AsRef<Path>,
        source_sha256: &str,
    ) -> Result<()> {
        let pin = archive_pin(source_sha256)?;
        let path = path_to_cstring(path.as_ref())?;
        let keyring = path_to_cstring(keyring.as_ref())?;
        let stage = path_to_cstring(staging_dir.as_ref())?;
        self.with_input(pin, |handle, digest| unsafe {
            sys::antfly_db_import_encrypted_file_pinned(
                handle,
                path.as_ptr(),
                keyring.as_ptr(),
                stage.as_ptr(),
                digest,
            )
        })
    }

    /// Imports a portable Antfly backup archive into this empty database.
    /// [`Error::OutcomeUnknown`] means the live handle adopted the imported
    /// generation, but crash durability could not be confirmed; inspect the
    /// handle and do not retry automatically.
    pub fn import_backup(&self, backup: impl AsRef<[u8]>) -> Result<()> {
        self.with_input(backup.as_ref(), |h, input| unsafe {
            sys::antfly_db_import_backup(h, input)
        })
    }

    /// Stream a plaintext `.afb` into this empty, writable database under its
    /// current storage policy. Supply the trusted SHA-256 of the entire file
    /// (including its checksum) as 64 hex digits to pin it before publication.
    /// Requires a native library exporting `antfly_db_import_backup_file`.
    /// On [`Error::OutcomeUnknown`], inspect the handle before retrying.
    pub fn import_backup_file(
        &self,
        path: impl AsRef<Path>,
        source_sha256: Option<&str>,
    ) -> Result<()> {
        if !path_has_suffix(path.as_ref(), ".afb") {
            return Err(Error::InvalidArgument);
        }
        let path = path_to_cstring(path.as_ref())?;
        let pin = source_sha256
            .map(archive_pin)
            .transpose()?
            .unwrap_or_default();
        self.with_input(pin, |handle, digest| unsafe {
            sys::antfly_db_import_backup_file(handle, path.as_ptr(), digest)
        })
    }

    /// Runs Lite integrity checks and returns the JSON result.
    pub fn check_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_lite_check_json(h, out) })
    }

    /// Compacts free space and returns the JSON result.
    pub fn vacuum_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_lite_vacuum_json(h, out) })
    }

    /// Drains maintenance, compacts indexes, vacuums free space, and
    /// returns the JSON result.
    pub fn compact_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_lite_compact_json(h, out) })
    }

    /// Copies a stable Lite snapshot to `dest_path`, which must end in
    /// `.aflite`.
    pub fn copy_stable_snapshot_json(
        &self,
        dest_path: impl AsRef<Path>,
        replace: bool,
    ) -> Result<Vec<u8>> {
        let dest_path = dest_path.as_ref();
        if !path_has_suffix(dest_path, ".aflite") {
            return Err(Error::InvalidArgument);
        }
        let c_dest = path_to_cstring(dest_path)?;
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            check(unsafe {
                sys::antfly_lite_copy_stable_snapshot_json(
                    handle,
                    c_dest.as_ptr(),
                    replace,
                    &mut out,
                )
            })?;
            Ok(unsafe { take_buffer(out) })
        })
    }

    // -- Batch / documents --------------------------------------------------

    /// Applies write intents at `timestamp_ns`.
    pub fn batch(&self, writes: &[WriteIntent], timestamp_ns: u64) -> Result<()> {
        self.with_handle(|handle| {
            // Keep every borrowed antfly_slice's backing bytes alive for the
            // duration of the call by holding the WriteIntent Vecs (`writes`)
            // borrowed for the whole closure, and building the antfly_slice
            // array from them just before the call.
            let c_writes: Vec<sys::antfly_write_intent> = writes
                .iter()
                .map(|w| sys::antfly_write_intent {
                    key: borrow_slice(&w.key),
                    value: borrow_slice(&w.value),
                    is_delete: w.delete,
                })
                .collect();
            let ptr = if c_writes.is_empty() {
                std::ptr::null()
            } else {
                c_writes.as_ptr()
            };
            check_outcome(unsafe {
                sys::antfly_db_batch(
                    handle,
                    ptr,
                    c_writes.len(),
                    std::ptr::null(),
                    0,
                    timestamp_ns,
                    0,
                )
            })
        })
    }

    /// Applies a public Antfly batch request and returns the JSON result.
    /// An `OutcomeUnknown` failure carries its outcome receipt (see
    /// [`Error::outcome_receipt`]).
    pub fn batch_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        let request = request.as_ref();
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            let code =
                unsafe { sys::antfly_db_batch_json(handle, borrow_slice(request), &mut out) };
            if let Err(error) = check_outcome(code) {
                unsafe { take_buffer(out) };
                return Err(error);
            }
            Ok(unsafe { take_buffer(out) })
        })
    }

    /// Resolves an outcome receipt from an `OutcomeUnknown` batch or
    /// autocommit SQL write, on any handle for the same database. Returns
    /// [`Error::Stalled`] while the uncertain commit is not reconciled yet:
    /// retry on a Lite database; for a directory database, close the issuing
    /// handle and reopen first.
    pub fn outcome_receipt_status(&self, receipt: &str) -> Result<OutcomeReceiptStatus> {
        self.with_handle(|handle| {
            let mut status: u8 = 0;
            check(unsafe {
                sys::antfly_db_outcome_receipt_status(
                    handle,
                    borrow_slice(receipt.as_bytes()),
                    &mut status,
                )
            })?;
            match status {
                sys::ANTFLY_OUTCOME_RECEIPT_APPLIED => Ok(OutcomeReceiptStatus::Applied),
                sys::ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED => Ok(OutcomeReceiptStatus::NotApplied),
                _ => Err(Error::Internal),
            }
        })
    }

    /// Removes a resolved receipt's durable marker; afterwards the receipt
    /// can no longer be resolved.
    pub fn forget_outcome_receipt(&self, receipt: &str) -> Result<()> {
        self.with_input(receipt.as_bytes(), |h, input| unsafe {
            sys::antfly_db_outcome_receipt_forget(h, input)
        })
    }

    /// Returns the JSON lookup result for `key`.
    pub fn lookup_json(&self, key: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(key.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_lookup_json(h, input, out)
        })
    }

    /// Returns the raw stored bytes for `key`.
    pub fn get_raw(&self, key: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(key.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_get_raw(h, input, out)
        })
    }

    // -- Schema / indexes / enrichments -------------------------------------

    pub fn schema_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_get_schema_json(h, out) })
    }

    pub fn set_schema_json(&self, schema: impl AsRef<[u8]>) -> Result<()> {
        self.with_input(schema.as_ref(), |h, input| unsafe {
            sys::antfly_db_set_schema_json(h, input)
        })
    }

    /// Drains pending enrichment and index work.
    pub fn run_until_idle(&self) -> Result<()> {
        self.with_handle(|handle| check(unsafe { sys::antfly_db_run_until_idle(handle) }))
    }

    /// Drains pending enrichment and index work and returns the post-drain
    /// pending work stats JSON.
    pub fn run_until_idle_json(&self) -> Result<Vec<u8>> {
        self.with_handle(|handle| {
            let mut out = antfly_buffer::default();
            // Capture the thread-local detail before freeing any diagnostic.
            let status = check(unsafe { sys::antfly_db_run_until_idle_json(handle, &mut out) });
            unsafe { take_idle_buffer(&mut out, status) }
        })
    }

    pub fn pending_work_stats_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_pending_work_stats_json(h, out) })
    }

    /// Per-enrichment output counts by origin (seeded, generated, external,
    /// pending) over at most `limit` documents from `from_key`; page with the
    /// response's `next` key until it is null.
    pub fn artifact_origin_counts_json(
        &self,
        from_key: impl AsRef<[u8]>,
        limit: u32,
    ) -> Result<Vec<u8>> {
        self.with_input_output(from_key.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_artifact_origin_counts_json(h, input, limit, out)
        })
    }

    pub fn indexes_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_list_indexes_json(h, out) })
    }

    /// Render the durable template and follow key aliases, without writes or ANN search.
    pub fn render_resolver_key_json(
        &self,
        resolver: &str,
        mention: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(mention.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_render_resolver_key_json(
                h,
                borrow_slice(resolver.as_bytes()),
                input,
                out,
            )
        })
    }

    /// Resolve text or extraction mentions, including aliases and ANN, without writes.
    /// Execute native memory policy without an HTTP server or extension.
    pub fn memory_json(&self, space: &str, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_memory_json(h, borrow_slice(space.as_bytes()), input, out)
        })
    }

    pub fn resolve_query_json(&self, resolver: &str, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_resolve_query_json(h, borrow_slice(resolver.as_bytes()), input, out)
        })
    }

    /// Persist a {"key","target"} redirect. Drain to re-key existing resolution edges.
    pub fn merge_resolver_keys_json(
        &self,
        resolver: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<()> {
        self.with_input(request.as_ref(), |h, input| unsafe {
            sys::antfly_db_merge_resolver_keys_json(h, borrow_slice(resolver.as_bytes()), input)
        })
    }

    /// Undo a redirect, optionally pinning its former target distinct.
    pub fn unmerge_resolver_key_json(
        &self,
        resolver: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_unmerge_resolver_key_json(
                h,
                borrow_slice(resolver.as_bytes()),
                input,
                out,
            )
        })
    }

    /// Atomically add or remove runtime key and normalized-text suppressions.
    pub fn suppress_resolver_keys_json(
        &self,
        resolver: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_suppress_resolver_keys_json(
                h,
                borrow_slice(resolver.as_bytes()),
                input,
                out,
            )
        })
    }

    /// Remove runtime suppression of a key; declarative rules remain effective.
    pub fn unsuppress_resolver_key_json(
        &self,
        resolver: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_unsuppress_resolver_key_json(
                h,
                borrow_slice(resolver.as_bytes()),
                input,
                out,
            )
        })
    }

    /// Inspect one resolver's durable curation, or all identities for an empty name.
    pub fn resolver_curation_json(&self, resolver: &str) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe {
            sys::antfly_db_resolver_curation_json(h, borrow_slice(resolver.as_bytes()), out)
        })
    }

    /// Page reviews or submit a decision bound to the displayed artifact.
    pub fn resolver_reviews_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_resolver_reviews_json(h, input, out)
        })
    }

    /// Propose an entity correction; repeated action and keys retain the existing decision.
    pub fn propose_curation_json(&self, table: &str, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_propose_curation_json(h, borrow_slice(table.as_bytes()), input, out)
        })
    }

    /// List the persistent entity review queue with bounded keyset pagination.
    pub fn list_curation_proposals_json(
        &self,
        table: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_list_curation_proposals_json(
                h,
                borrow_slice(table.as_bytes()),
                input,
                out,
            )
        })
    }

    /// Inspect a persistent proposal by its stable identifier.
    pub fn get_curation_proposal_json(&self, table: &str, id: &str) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe {
            sys::antfly_db_get_curation_proposal_json(
                h,
                borrow_slice(table.as_bytes()),
                borrow_slice(id.as_bytes()),
                out,
            )
        })
    }

    /// Accept or reject a proposal; retry incomplete fanout to resume durable receipts.
    pub fn decide_curation_proposal_json(
        &self,
        table: &str,
        id: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_decide_curation_proposal_json(
                h,
                borrow_slice(table.as_bytes()),
                borrow_slice(id.as_bytes()),
                input,
                out,
            )
        })
    }

    /// Fan out a correction across resolver namespaces targeting this entity.
    pub fn curate_entity_json(
        &self,
        table: &str,
        key: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_curate_entity_json(
                h,
                borrow_slice(table.as_bytes()),
                borrow_slice(key.as_bytes()),
                input,
                out,
            )
        })
    }

    /// List active and retired identities, including durable merges.
    pub fn resolver_identities_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_list_resolver_identities_json(h, out) })
    }

    /// Discard retired identity metadata; artifacts and canonical rows remain.
    /// Delete source documents for artifact cleanup, then explicitly delete
    /// unused canonical rows. Busy is retryable.
    pub fn drop_resolver_identity(&self, name: &str) -> Result<bool> {
        self.with_handle(|handle| {
            let mut deleted = false;
            check(unsafe {
                sys::antfly_db_drop_resolver_identity(
                    handle,
                    borrow_slice(name.as_bytes()),
                    &mut deleted,
                )
            })?;
            Ok(deleted)
        })
    }

    /// Atomically reset or migrate resolver identities; drain afterward.
    /// Retry the identical request on Busy.
    pub fn set_resolver_namespace_json(
        &self,
        resolver: &str,
        request: impl AsRef<[u8]>,
    ) -> Result<()> {
        self.with_input(request.as_ref(), |h, input| unsafe {
            sys::antfly_db_set_resolver_namespace_json(h, borrow_slice(resolver.as_bytes()), input)
        })
    }

    /// Add or replace an index; retry the identical request on Busy.
    /// A graph replaces command registers a resumable background shadow. The
    /// old index serves until activation; absent old indexes behave like add.
    /// Optional wait:{timeout_ms:N} waits for activation. A deadline Busy leaves
    /// the accepted shadow running; pending work stats expose its progress.
    pub fn add_index_json(&self, config: impl AsRef<[u8]>) -> Result<()> {
        self.with_input(config.as_ref(), |h, input| unsafe {
            sys::antfly_db_add_index_json(h, input)
        })
    }

    /// Deletes an index by name and reports whether it existed.
    /// Retire an index, returning whether it existed. Busy is retryable.
    pub fn delete_index(&self, name: &str) -> Result<bool> {
        self.with_handle(|handle| {
            let mut deleted = false;
            check(unsafe {
                sys::antfly_db_delete_index(handle, borrow_slice(name.as_bytes()), &mut deleted)
            })?;
            Ok(deleted)
        })
    }

    /// Cancel a running or failed shadow by its new name; idempotent.
    pub fn cancel_replacement(&self, name: &str) -> Result<bool> {
        self.with_handle(|handle| {
            let mut deleted = false;
            check(unsafe {
                sys::antfly_db_cancel_replacement(
                    handle,
                    borrow_slice(name.as_bytes()),
                    &mut deleted,
                )
            })?;
            Ok(deleted)
        })
    }

    pub fn enrichments_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_list_enrichments_json(h, out) })
    }

    pub fn add_enrichment_json(&self, config: impl AsRef<[u8]>) -> Result<()> {
        self.with_input(config.as_ref(), |h, input| unsafe {
            sys::antfly_db_add_enrichment_json(h, input)
        })
    }

    /// Deletes an enrichment by kind and name and reports whether it
    /// existed.
    pub fn delete_enrichment(&self, kind: &str, name: &str) -> Result<bool> {
        self.with_handle(|handle| {
            let mut deleted = false;
            check(unsafe {
                sys::antfly_db_delete_enrichment(
                    handle,
                    borrow_slice(kind.as_bytes()),
                    borrow_slice(name.as_bytes()),
                    &mut deleted,
                )
            })?;
            Ok(deleted)
        })
    }

    // -- Scan / stats / search ----------------------------------------------

    pub fn scan_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_scan_json(h, input, out)
        })
    }

    pub fn stats_json(&self) -> Result<Vec<u8>> {
        self.read_buffer(|h, out| unsafe { sys::antfly_db_stats_json(h, out) })
    }

    pub fn search_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_search_json(h, input, out)
        })
    }

    /// Executes a packed dense-vector wire search request.
    pub fn dense_search_wire(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_search_dense_wire(h, input, out)
        })
    }

    /// Executes a packed text-match wire search request.
    pub fn text_match_wire(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_search_text_match_wire(h, input, out)
        })
    }

    /// Executes a packed text-term wire search request.
    pub fn text_term_wire(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_search_text_term_wire(h, input, out)
        })
    }

    /// Executes a packed text-match-phrase wire search request.
    pub fn text_match_phrase_wire(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_search_text_match_phrase_wire(h, input, out)
        })
    }

    /// Aggregates hits from a JSON request.
    pub fn aggregate_hits_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_aggregate_hits_json(h, input, out)
        })
    }

    /// Looks up an artifact by base64 artifact ID.
    pub fn lookup_artifact_json(&self, artifact_id_base64: &str) -> Result<Vec<u8>> {
        self.with_input_output(artifact_id_base64.as_bytes(), |h, input, out| unsafe {
            sys::antfly_db_lookup_artifact_json(h, input, out)
        })
    }

    pub fn extract_enrichments_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_extract_enrichments_json(h, input, out)
        })
    }

    pub fn compute_enrichments_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_compute_enrichments_json(h, input, out)
        })
    }

    // -- Graph ---------------------------------------------------------------

    /// Returns graph edges for `key` from a graph index. `edge_type` of
    /// `""` matches every edge type.
    pub fn edges_json(
        &self,
        index_name: &str,
        key: &str,
        edge_type: &str,
        direction: GraphDirection,
    ) -> Result<Vec<u8>> {
        self.graph_lookup(
            index_name,
            key,
            edge_type,
            direction.as_u8(),
            |h, i, k, e, d, out| unsafe { sys::antfly_db_get_edges_json(h, i, k, e, d, out) },
        )
    }

    pub fn traverse_edges_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_traverse_edges_json(h, input, out)
        })
    }

    pub fn execute_graph_queries_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_execute_graph_queries_json(h, input, out)
        })
    }

    /// Returns graph neighbors for `key` from a graph index. `edge_type` of
    /// `""` matches every edge type.
    pub fn neighbors_json(
        &self,
        index_name: &str,
        key: &str,
        edge_type: &str,
        direction: GraphDirection,
    ) -> Result<Vec<u8>> {
        self.graph_lookup(
            index_name,
            key,
            edge_type,
            direction.as_u8(),
            |h, i, k, e, d, out| unsafe { sys::antfly_db_get_neighbors_json(h, i, k, e, d, out) },
        )
    }

    pub fn find_shortest_path_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_find_shortest_path_json(h, input, out)
        })
    }

    pub fn find_k_shortest_paths_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_find_k_shortest_paths_json(h, input, out)
        })
    }

    pub fn match_pattern_json(&self, request: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.with_input_output(request.as_ref(), |h, input, out| unsafe {
            sys::antfly_db_match_pattern_json(h, input, out)
        })
    }
}

/// # Safety
/// `out` must be the caller-owned output of antfly_db_run_until_idle_json.
unsafe fn take_idle_buffer(out: &mut antfly_buffer, status: Result<()>) -> Result<Vec<u8>> {
    if let Err(error) = status {
        unsafe { sys::antfly_buffer_free(out) };
        return Err(error);
    }
    Ok(unsafe { take_buffer(std::mem::take(out)) })
}

impl Drop for Database {
    fn drop(&mut self) {
        self.close_inner();
    }
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("open", &self.gate.is_open())
            .finish()
    }
}

/// Decodes a base64 artifact ID without opening a database.
pub fn decode_artifact_id_json(artifact_id_base64: &str) -> Result<Vec<u8>> {
    let mut out = antfly_buffer::default();
    check(unsafe {
        sys::antfly_decode_artifact_id_json(borrow_slice(artifact_id_base64.as_bytes()), &mut out)
    })?;
    Ok(unsafe { take_buffer(out) })
}

#[cfg(all(test, feature = "libantfly"))]
#[test]
fn idle_failure_releases_native_diagnostic_and_preserves_status() {
    std::thread::Builder::new()
        .stack_size(MIN_THREAD_STACK_SIZE)
        .spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            let db = Database::create_hosted(dir.path().join("idle.aflite")).unwrap();
            // Simulate a stalled return with the same owned allocation as a
            // successful call, without forcing a real index timeout.
            let mut out = antfly_buffer::default();
            db.with_handle(|handle| {
                check(unsafe { sys::antfly_db_run_until_idle_json(handle, &mut out) })
            })
            .unwrap();
            assert!(!out.ptr.is_null() && out.len > 0);
            let stalled = Error::Native {
                code: sys::ANTFLY_STALLED,
                detail: "RunUntilIdleNoProgress".into(),
            };
            let error = unsafe { take_idle_buffer(&mut out, Err(stalled)) }.unwrap_err();
            assert!(out.ptr.is_null() && out.len == 0);
            assert_eq!(error.kind(), Error::Stalled);
            assert_eq!(error.detail(), Some("RunUntilIdleNoProgress"));
        })
        .unwrap()
        .join()
        .unwrap();
}
