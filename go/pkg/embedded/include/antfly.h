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

#ifndef ANTFLY_H
#define ANTFLY_H

/* ABI implemented by this header; compare with antfly_abi_version() at runtime. */
#define ANTFLY_ABI_VERSION 3

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum antfly_error_code {
    ANTFLY_OK = 0,
    ANTFLY_INVALID_ARGUMENT = 1,
    ANTFLY_NOT_FOUND = 2,
    ANTFLY_VERSION_CONFLICT = 3,
    ANTFLY_INTENT_CONFLICT = 4,
    ANTFLY_TXN_NOT_FOUND = 5,
    ANTFLY_BUSY = 6,
    /* The operation may have taken effect: it was published but crash
     * durability could not be confirmed, or a failure left it unknown whether
     * it applied. Inspect the affected data; do not retry automatically. */
    ANTFLY_OUTCOME_UNKNOWN = 7,
    /* The operation requires a capability unavailable on this platform or
     * filesystem. Retrying unchanged will not succeed. */
    ANTFLY_UNSUPPORTED = 8,
    /* Derived work stalled or a worker failed. A batch may already have
     * committed its primary write; inspect the error detail and pending-work
     * diagnostics. Do not replay a batch reported as committed. Repair or
     * reopen the database; primary-only writes may still succeed. */
    ANTFLY_STALLED = 9,
    /* The operation was cancelled, including a pending replacement or a
     * progress/stream callback returning false. */
    ANTFLY_CANCELLED = 10,
    /* Stable replacement precondition failures, distinct from malformed input. */
    ANTFLY_REPLACEMENT_FAILED = 11,
    ANTFLY_REPLACEMENT_PENDING = 12,
    ANTFLY_REPLACEMENT_CONFIGURATION_MISMATCH = 13,
    ANTFLY_INTERNAL = 255,
} antfly_error_code;

/*
 * C ABI conventions:
 *
 * - Functions return ANTFLY_OK on success. Any other antfly_error_code is an
 *   error and should be handled with the stable strings returned by
 *   antfly_error_code_name and antfly_error_code_description.
 * - ANTFLY_OUTCOME_UNKNOWN is not safe to retry automatically: the operation
 *   may have taken effect. Either it was published in the running process but
 *   crash durability was not confirmed, or a failure left it unknown whether
 *   it applied. Inspect the affected data (or the caller-supplied destination)
 *   before deciding how to proceed.
 * - ANTFLY_UNSUPPORTED is not transient. For file restore operations it can
 *   mean the source filesystem lacks required advisory locking; copy the
 *   archive to a supported local filesystem before retrying.
 * - antfly_slice is borrowed input. The caller owns the memory and must keep it
 *   valid for the duration of the call.
 * - antfly_buffer is owned output. On success, the caller owns the returned
 *   memory and must release it with antfly_buffer_free, or
 *   antfly_buffer_free_zero when the bytes may contain sensitive data.
 * - Status, maintenance, backup, restore, check, and snapshot calls reset
 *   antfly_buffer outputs to {NULL, 0} before validating arguments. Other
 *   buffer-returning calls require a valid output pointer and only transfer
 *   ownership after ANTFLY_OK.
 * - antfly_db handles are owned by the caller after a successful open and
 *   must be closed with antfly_db_close. Closing NULL, an already closed
 *   handle, or a handle closed concurrently is allowed.
 * - Search result structs own nested allocations only after ANTFLY_OK and must
 *   be released with their matching *_free function.
 *
 * Naming: antfly_* functions are library-level and take no database handle;
 * antfly_db_* functions take an antfly_db handle of any storage kind;
 * antfly_lite_* functions operate on the .aflite single-file format itself,
 * plus shortcuts for opening one; antfly_inference_* functions take an
 * antfly_inference handle and run inference without a database.
 */

/* An open database. Opaque; see antfly_db_open_with_options. */
typedef struct antfly_db antfly_db;

typedef enum antfly_txn_status {
    ANTFLY_TXN_PENDING = 0,
    ANTFLY_TXN_COMMITTED = 1,
    ANTFLY_TXN_ABORTED = 2,
} antfly_txn_status;

typedef struct antfly_slice {
    const uint8_t *ptr;
    size_t len;
} antfly_slice;

typedef struct antfly_buffer {
    uint8_t *ptr;
    size_t len;
} antfly_buffer;

#define ANTFLY_OPEN_MODE_WRITER 0u
#define ANTFLY_OPEN_MODE_READONLY 1u
#define ANTFLY_OPEN_MODE_STATUS_ONLY 2u

#define ANTFLY_STORAGE_KIND_DIRECTORY 0u
#define ANTFLY_STORAGE_KIND_LITE 1u

#define ANTFLY_PROFILE_NATIVE 0u
#define ANTFLY_PROFILE_HOSTED 1u

#define ANTFLY_OPEN_FLAG_NO_SYNC (1u << 0)
#define ANTFLY_OPEN_FLAG_TTL_CLEANUP (1u << 1)
#define ANTFLY_OPEN_FLAG_REMOTE_PROVIDER_CONFIGURED (1u << 2)
#define ANTFLY_OPEN_FLAG_LOCAL_RUNTIME_CONFIGURED (1u << 3)
#define ANTFLY_OPEN_FLAG_GENERATED_ENRICHMENT_REPLAY (1u << 4)

/* `inference.mode` values reported by antfly_db_status_json. */
#define ANTFLY_INFERENCE_MODE_CALLER_SUPPLIED_OR_DISABLED "caller_supplied_or_disabled"
#define ANTFLY_INFERENCE_MODE_CALLER_SUPPLIED_ARTIFACTS "caller_supplied_artifacts"
#define ANTFLY_INFERENCE_MODE_REMOTE_PROVIDER "remote_provider"
#define ANTFLY_INFERENCE_MODE_LOCAL_EMBEDDED "local_embedded"
#define ANTFLY_INFERENCE_MODE_MANUAL_MAINTENANCE "manual_maintenance"
#define ANTFLY_INFERENCE_MODE_DISABLED_DEFERRED "disabled_deferred"

typedef struct antfly_open_options {
    uint32_t abi_size;
    uint32_t storage_kind;
    uint32_t open_mode;
    uint32_t profile;
    uint32_t flags;
    uint32_t reserved0;
    uint64_t map_size;
    bool ttl_cleanup_enabled;
    bool ttl_cleanup_lease_owned;
    uint32_t ttl_cleanup_batch_size;
    antfly_slice ttl_cleanup_owner_id;
    uint64_t ttl_cleanup_lease_ttl_ms;
    uint64_t ttl_cleanup_interval_ms;
    uint64_t ttl_cleanup_grace_period_ns;
    /* Explicit embedded-inference resource-budget overrides in MiB, 0
     * meaning automatic/host-detected sizing. Only consulted when `flags`
     * carries ANTFLY_OPEN_FLAG_LOCAL_RUNTIME_CONFIGURED; mirror the antfly
     * CLI's --inference-host-budget-mb/--inference-backend-budget-mb/
     * --process-memory-budget-mb. */
    uint32_t inference_host_budget_mb;
    uint32_t inference_backend_budget_mb;
    uint32_t inference_process_memory_budget_mb;
    uint32_t inference_combined_budget_mb;
    uint32_t inference_kv_budget_mb;
    uint32_t inference_scratch_budget_mb;
    /* Milliseconds to retry Lite admission while another process holds the
     * writer lease or advances the allocator checkpoint (ANTFLY_BUSY), like
     * sqlite3_busy_timeout. 0 fails immediately. Mutation bodies are never
     * replayed by this admission retry. A successful proof may admit an
     * unchanged tip after the timeout if no lease wait is needed. */
    uint64_t busy_timeout_ms;
    uint64_t reserved[4];
    /* Optional operator-owned JSON object of inference connections, copied on open. */
    antfly_slice inference_connections_json;
#if UINTPTR_MAX == UINT32_MAX
    uint8_t inference_connections_padding[8];
#endif
    /* Optional model directory for database enrichments; empty uses default. */
    antfly_slice models_dir;
} antfly_open_options;

/*
 * Call antfly_open_options_init before setting fields manually. The abi_size
 * field must remain the value returned by antfly_open_options_size so future
 * library versions can detect the caller's struct layout.
 */


typedef struct antfly_write_intent {
    antfly_slice key;
    antfly_slice value;
    bool is_delete;
} antfly_write_intent;

typedef struct antfly_version_predicate {
    antfly_slice key;
    uint64_t expected_version;
} antfly_version_predicate;

typedef struct antfly_dense_search_hit {
    uint8_t *id_ptr;
    size_t id_len;
    float score;
} antfly_dense_search_hit;

typedef struct antfly_dense_search_result {
    antfly_dense_search_hit *hits_ptr;
    size_t hit_count;
    uint32_t total_hits;
    uint64_t identity_read_generation;
} antfly_dense_search_result;

typedef struct antfly_packed_dense_search_hit {
    size_t id_offset;
    size_t id_len;
    float score;
} antfly_packed_dense_search_hit;

typedef struct antfly_packed_dense_search_result {
    antfly_packed_dense_search_hit *hits_ptr;
    size_t hit_count;
    uint32_t total_hits;
    uint8_t *ids_ptr;
    size_t ids_len;
    uint64_t identity_read_generation;
} antfly_packed_dense_search_result;

typedef struct antfly_dense_search_profile {
    uint64_t total_ns;
    uint64_t index_lookup_ns;
    uint64_t search_ns;
    uint64_t hits_ns;
    uint64_t fallback_ns;
    uint64_t hbc_total_ns;
    uint64_t hbc_setup_ns;
    uint64_t hbc_root_load_ns;
    uint64_t hbc_node_cache_miss_ns;
    uint64_t hbc_node_cache_misses;
    uint64_t hbc_quantized_cache_miss_ns;
    uint64_t hbc_quantized_cache_misses;
    uint64_t hbc_child_expand_ns;
    uint64_t hbc_leaf_score_ns;
    uint64_t hbc_rerank_ns;
    uint64_t hbc_rerank_vector_load_ns;
    uint64_t hbc_rerank_distance_ns;
    uint64_t hbc_nodes_visited;
    uint64_t hbc_leaves_explored;
    uint64_t hbc_reranked_vectors;
    uint32_t hit_count;
    uint32_t total_hits;
    bool used_fast_path;
} antfly_dense_search_profile;

typedef struct antfly_dense_wire_search_profile {
    uint64_t total_ns;
    uint64_t decode_ns;
    uint64_t search_ns;
    uint64_t resolve_ns;
    uint64_t encode_ns;
    uint64_t fallback_ns;
    uint64_t hbc_total_ns;
    uint64_t hbc_setup_ns;
    uint64_t hbc_root_load_ns;
    uint64_t hbc_node_cache_miss_ns;
    uint64_t hbc_node_cache_misses;
    uint64_t hbc_quantized_cache_miss_ns;
    uint64_t hbc_quantized_cache_misses;
    uint64_t hbc_child_expand_ns;
    uint64_t hbc_leaf_score_ns;
    uint64_t hbc_rerank_ns;
    uint64_t hbc_rerank_vector_load_ns;
    uint64_t hbc_rerank_distance_ns;
    uint64_t hbc_nodes_visited;
    uint64_t hbc_leaves_explored;
    uint64_t hbc_reranked_vectors;
    uint32_t hit_count;
    uint32_t total_hits;
    bool used_fast_path;
} antfly_dense_wire_search_profile;

typedef struct antfly_scan_hash_entry {
    uint8_t *id_ptr;
    size_t id_len;
    uint64_t hash;
} antfly_scan_hash_entry;

typedef struct antfly_scan_hash_result {
    antfly_scan_hash_entry *entries_ptr;
    size_t entry_count;
} antfly_scan_hash_result;

uint32_t antfly_abi_version(void);
uint32_t antfly_open_options_size(void);
/* Borrowed thread-local detail for the last error-code-returning call. Empty
 * on success or when no concrete validation detail is available. Copy before
 * another call on this thread; this accessor never changes the detail. */
const char *antfly_last_error_detail(void);
/* Code associated with the retained detail; ANTFLY_OK after success. */
antfly_error_code antfly_last_error_code(void);
const char *antfly_error_code_name(antfly_error_code code);
const char *antfly_error_code_description(antfly_error_code code);
antfly_error_code antfly_open_options_init(antfly_open_options *options);

/*
 * Threading contract, like sqlite3_threadsafe(). ANTFLY_THREADING_SERIALIZED
 * means any thread may call any function on any handle concurrently: reads
 * run in parallel, writes on one handle queue behind each other, and schema
 * or admin changes wait for in-flight calls. See zig/CAPI.md "Thread Safety".
 */
#define ANTFLY_THREADING_SERIALIZED 1u
/*
 * Minimum native stack, in bytes, for any thread that calls into libantfly.
 * The storage engine keeps sizable buffers on the stack; release builds use
 * about 2 MiB at peak and debug builds more. 8 MiB is the Linux and macOS
 * main-thread default, but secondary threads are often smaller (512 KiB for
 * macOS pthreads, 2 MiB for Rust std threads): size them explicitly.
 */
#define ANTFLY_MIN_THREAD_STACK_SIZE (8u * 1024u * 1024u)
uint32_t antfly_threading_mode(void);

/*
 * Storage-neutral opens. ANTFLY_STORAGE_KIND_DIRECTORY opens a normal
 * single-node Antfly directory; ANTFLY_STORAGE_KIND_LITE opens a .aflite
 * single-file database. antfly_db_create_with_options has exclusive-create
 * semantics for ANTFLY_STORAGE_KIND_LITE; directory storage is opened (and
 * created if missing) with antfly_db_open_with_options. NULL options open
 * directory storage with defaults.
 */
antfly_error_code antfly_db_open(const char *path, antfly_db **out_db);
antfly_error_code antfly_db_open_with_options(
    const char *path,
    const antfly_open_options *options,
    antfly_db **out_db
);
/* Encrypt the root and named table directory primaries. A writer enrolls a
 * fresh directory. Every reopen requires the same stable opaque owner and
 * a keyring containing the pinned wrapping key. The caller owns the strings
 * for the duration of this call. NULL options select a directory writer.
 * Explicit options must select synchronous directory storage. */
antfly_error_code antfly_db_open_with_keyring(const char *path, const char *owner, const char *keyring, const antfly_open_options *options, antfly_db **out_db);
antfly_error_code antfly_db_create_with_options(
    const char *path,
    const antfly_open_options *options,
    antfly_db **out_db
);
void antfly_db_close(antfly_db *db);

/*
 * Shortcuts for ANTFLY_STORAGE_KIND_LITE with default options.
 * antfly_lite_create* creates a new .aflite database; antfly_lite_open*
 * opens an existing one and never creates a missing file or migrates a
 * pre-release layout.
 */
/* Encrypted Lite files. The keyring path is borrowed only for this call.
 * NULL options select the default Lite writer. Explicit options must select
 * ANTFLY_STORAGE_KIND_LITE with synchronous storage. */
antfly_error_code antfly_lite_open_with_keyring(const char *path, const char *file_keyring, const antfly_open_options *options, antfly_db **out_db);
antfly_error_code antfly_lite_create_with_keyring(const char *path, const char *file_keyring, const antfly_open_options *options, antfly_db **out_db);
antfly_error_code antfly_lite_open(const char *path, antfly_db **out_db);
antfly_error_code antfly_lite_create(const char *path, antfly_db **out_db);
antfly_error_code antfly_lite_open_hosted(const char *path, antfly_db **out_db);
antfly_error_code antfly_lite_create_hosted(const char *path, antfly_db **out_db);
antfly_error_code antfly_lite_open_readonly(const char *path, antfly_db **out_db);
antfly_error_code antfly_lite_open_status_only(const char *path, antfly_db **out_db);

/* Storage identity, stats, pending work, inference state, and capabilities. */
antfly_error_code antfly_db_status_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_db_capabilities_json(antfly_db *db, antfly_buffer *out);

/*
 * Portable .afb backups work across storage kinds: a backup of either kind
 * restores or imports into either kind. antfly_db_import_backup requires an
 * empty database with no open table handles, SQL sessions, or cursors.
 * Archives contain the complete catalog and every live table namespace.
 * Backup/import require the database handle. antfly_restore_backup_json and
 * antfly_restore_backup_file_json create a new database at dest_path whose
 * storage kind comes from `options` (NULL means directory storage); other
 * option fields apply when the restored database is opened. `replace`
 * atomically replaces an existing destination.
 */
antfly_error_code antfly_db_backup(antfly_db *db, antfly_buffer *out);
/** Portable backup with optional {"tables":["default","healthy"]} scope.
 * Explicit scope includes default and exactly the named tables. Full backup
 * fails closed if any table is unavailable; it never silently omits data. */
antfly_error_code antfly_db_backup_json(antfly_db *db, antfly_slice options_json, antfly_buffer *out);
/** Stream plaintext to a private file and atomically replace path (.afb).
 * options_json accepts the same scope as antfly_db_backup_json or an empty
 * slice for all tables. Managed tables require encrypted export. */
antfly_error_code antfly_db_backup_file(antfly_db *db, const char *path, antfly_slice options_json);
/** Stream a plaintext .afb into an empty, writable database. The mounted
 * destination keeps its storage encryption policy. Pass an empty source_sha256
 * slice or 64 ASCII hex digits pinning the entire input, including the AFB
 * checksum. Verify the checksum and any pin before publishing the generation.
 * Use antfly_db_import_encrypted_file for an encrypted .afe archive. */
antfly_error_code antfly_db_import_backup_file(antfly_db *db, const char *path,
    antfly_slice source_sha256);
/** Stream a database archive to a new .afe file with an independent keyring.
 * options_json may be empty or contain the same tables array as backup_json. */
antfly_error_code antfly_db_backup_encrypted_file(antfly_db *db, const char *path,
    const char *keyring, antfly_slice options_json);
/** Stream an archive into an unpublished generation of the empty mounted database.
 * Publish after validation under the destination storage policy. staging_dir is
 * optional and may be NULL. Older libraries require protected plaintext scratch. */
antfly_error_code antfly_db_import_encrypted_file(antfly_db *db, const char *path,
    const char *keyring, const char *staging_dir);
/** Additionally require the SHA-256 of the complete AFE file, including the
 * wrapping envelope, as exactly 64 ASCII hex digits. A mismatch cannot publish. */
antfly_error_code antfly_db_import_encrypted_file_pinned(antfly_db *db, const char *path,
    const char *keyring, const char *staging_dir, antfly_slice source_sha256);
antfly_error_code antfly_db_import_backup(antfly_db *db, antfly_slice backup);
antfly_error_code antfly_restore_backup_json(
    const char *dest_path,
    const antfly_open_options *options,
    antfly_slice backup,
    bool replace,
    antfly_buffer *out
);
antfly_error_code antfly_restore_backup_file_json(
    const char *dest_path,
    const antfly_open_options *options,
    const char *backup_path,
    bool replace,
    antfly_buffer *out
);

/* Operations on the .aflite file format. */
antfly_error_code antfly_lite_check_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_lite_check_file_json(const char *path, antfly_buffer *out);
antfly_error_code antfly_lite_copy_stable_snapshot_json(
    antfly_db *db,
    const char *dest_path,
    bool replace,
    antfly_buffer *out
);
antfly_error_code antfly_lite_copy_stable_snapshot_file_json(
    const char *src_path,
    const char *dest_path,
    bool replace,
    antfly_buffer *out
);
antfly_error_code antfly_lite_compact_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_lite_vacuum_json(antfly_db *db, antfly_buffer *out);

void antfly_buffer_free(antfly_buffer *buffer);
void antfly_buffer_free_zero(antfly_buffer *buffer);
void antfly_dense_search_result_free(antfly_dense_search_result *result);
void antfly_packed_dense_search_result_free(antfly_packed_dense_search_result *result);
void antfly_scan_hash_result_free(antfly_scan_hash_result *result);

antfly_error_code antfly_db_batch(
    antfly_db *db,
    const antfly_write_intent *writes,
    size_t write_count,
    const antfly_version_predicate *predicates,
    size_t predicate_count,
    uint64_t timestamp_ns,
    uint8_t sync_level
);
/* request_json is the public batch body ("inserts", "deletes", "transforms"
 * with per-transform "expected_version", "seed_conflict", "sync_level").
 * The response reports the committed counts and, when the batch carried
 * artifact seeds, "seeds": [{key, name, outcome, existing_origin?}], one per
 * seeded output. Under the default "keep" a differing seed for output that is
 * already accepted is not applied and reports "conflict"; the rest of the
 * batch commits. */
antfly_error_code antfly_db_batch_json(
    antfly_db *db,
    antfly_slice request_json,
    antfly_buffer *out
);
/*
 * Binary counterpart to antfly_db_batch_json: request_buf is one length-
 * prefixed buffer instead of a JSON object (format in capi/batch_wire.zig),
 * carrying writes, deletes, transforms (version 2) and the sync_level
 * option; graph writes/deletes remain JSON-only. All integers are little-
 * endian and fixed width:
 *   u32 magic ("AFBW" = 0x41464257), u16 version (1 or 2),
 *   u8 sync_level (0 propose, 1 write, 2 full_text, 3 enrichments,
 *     4 full_index), u8 reserved (0),
 *   u32 write_count, u32 delete_count,
 *   write_count * { u32 key_len, key bytes, u32 value_len, value bytes },
 *   delete_count * { u32 key_len, key bytes },
 *   version 2 only: u32 transforms_len, transforms bytes -- the JSON batch
 *     "transforms" array (with per-transform "expected_version"), parsed by
 *     the same codec as antfly_db_batch_json; 0 means none.
 * As with antfly_db_batch_json, the response carries "seeds", the per-item
 * outcomes of any artifact seeds the batch carried.
 * Decoding never copies key/value bytes out of request_buf, so, like every
 * antfly_slice, it must stay valid for the duration of this call; out is an
 * ordinary owned antfly_buffer the caller frees with antfly_buffer_free.
 */
antfly_error_code antfly_db_batch_wire(
    antfly_db *db,
    antfly_slice request_buf,
    antfly_buffer *out
);
/* antfly_db_batch_wire with the same-call receipt, as antfly_db_batch_json_with_receipt below. */
antfly_error_code antfly_db_batch_wire_with_receipt(
    antfly_db *db,
    antfly_slice request_buf,
    antfly_buffer *out,
    antfly_buffer *receipt_out
);
/*
 * Outcome receipts. When an autocommit SQL write or a batch export returns
 * ANTFLY_OUTCOME_UNKNOWN, antfly_last_error_outcome_receipt (same thread,
 * before another call) returns a receipt string; SQL error bodies also carry
 * it as "outcome_receipt". antfly_db_outcome_receipt_status later resolves it
 * on any handle for the same database: *out_status is
 * ANTFLY_OUTCOME_RECEIPT_APPLIED or ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED.
 * It returns ANTFLY_STALLED until the uncertain commit is reconciled: a Lite
 * connection reconciles on its next call; a directory database must first be
 * closed by the handle that issued the receipt and reopened. Forget a receipt
 * once resolved; afterwards it can no longer be resolved.
 */
#define ANTFLY_OUTCOME_RECEIPT_APPLIED 1
#define ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED 2
antfly_error_code antfly_last_error_outcome_receipt(antfly_buffer *out);
/* antfly_db_batch_json that also returns the receipt (only on
 * ANTFLY_OUTCOME_UNKNOWN) in receipt_out, for bindings whose consecutive calls
 * may run on different threads. The caller frees receipt_out. */
antfly_error_code antfly_db_batch_json_with_receipt(
    antfly_db *db,
    antfly_slice request_json,
    antfly_buffer *out,
    antfly_buffer *receipt_out
);
/* antfly_db_batch with the same-call receipt, as above. */
antfly_error_code antfly_db_batch_with_receipt(
    antfly_db *db,
    const antfly_write_intent *writes,
    size_t write_count,
    const antfly_version_predicate *predicates,
    size_t predicate_count,
    uint64_t timestamp_ns,
    uint8_t sync_level,
    antfly_buffer *receipt_out
);
antfly_error_code antfly_db_outcome_receipt_status(
    antfly_db *db,
    antfly_slice receipt,
    uint8_t *out_status
);
antfly_error_code antfly_db_outcome_receipt_forget(
    antfly_db *db,
    antfly_slice receipt
);
antfly_error_code antfly_db_begin_transaction_with_id(
    antfly_db *db,
    const uint8_t (*txn_id)[16],
    uint64_t timestamp_ns,
    const antfly_slice *participants,
    size_t participant_count
);
antfly_error_code antfly_db_write_transaction(
    antfly_db *db,
    const uint8_t (*txn_id)[16],
    const antfly_write_intent *writes,
    size_t write_count,
    const antfly_version_predicate *predicates,
    size_t predicate_count
);
antfly_error_code antfly_db_resolve_intents(
    antfly_db *db,
    const uint8_t (*txn_id)[16],
    uint8_t status,
    uint64_t commit_version
);
antfly_error_code antfly_db_get_transaction_status(
    antfly_db *db,
    const uint8_t (*txn_id)[16],
    uint8_t *out_status
);
antfly_error_code antfly_db_get_commit_version(
    antfly_db *db,
    const uint8_t (*txn_id)[16],
    uint64_t *out_commit_version
);
antfly_error_code antfly_db_get_timestamp(antfly_db *db, antfly_slice key, uint64_t *out_timestamp);
antfly_error_code antfly_db_lookup_json(antfly_db *db, antfly_slice key, antfly_buffer *out);
antfly_error_code antfly_db_get_raw(antfly_db *db, antfly_slice key, antfly_buffer *out);
antfly_error_code antfly_db_get_schema_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_db_set_schema_json(antfly_db *db, antfly_slice schema_json);
/* A failed capacity reservation during maintenance returns ANTFLY_STALLED.
 * Inspect antfly_last_error_detail(), restore disk headroom and drain pending
 * work again. A primary write may already be committed. Do not resubmit it. */
antfly_error_code antfly_db_run_until_idle(antfly_db *db);
/* Also returns pending-work statistics or a best-effort diagnostic on failure.
 * Call antfly_buffer_free(out) for any returned buffer, including on error. */
antfly_error_code antfly_db_run_until_idle_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_db_pending_work_stats_json(antfly_db *db, antfly_buffer *out);
/* Migration progress for artifact seeding: per-enrichment output counts by
 * origin (seeded, generated, external, pending) over one page of at most
 * `limit` documents starting at `from_key` (inclusive). The response is
 * {"documents":n,"next":key|null,"enrichments":[{name,kind,seeded,generated,
 * external,pending}]}; page with `next` until it is null and sum. */
antfly_error_code antfly_db_artifact_origin_counts_json(antfly_db *db, antfly_slice from_key, uint32_t limit, antfly_buffer *out);
antfly_error_code antfly_db_replay_generated_enrichments_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_db_list_indexes_json(antfly_db *db, antfly_buffer *out);
/** Render a durable resolver's key without writes. Mention JSON: {"text","label"}.
 * Returns {"minted_key","key","table","config_generation"}; key follows configured aliases.
 * Free output with antfly_buffer_free. ANN matching is not performed. */
antfly_error_code antfly_db_render_resolver_key_json(antfly_db *db, antfly_slice resolver_name, antfly_slice mention_json, antfly_buffer *out_json);

/* Resolve {"text":"..."} through the resolver's configured asset extractor, or
 * {"extraction":{"entities":[...]}} through the same resolver. Includes aliases,
 * mention embeddings, ANN candidates and scoring. Returns {extraction,resolution}
 * with canonical doc_refs and decisions. Does not write documents or artifacts.
 * Requires an asset-scoped resolver; text requires an extractor producer. */
/** Execute the native memory/v1 contract on a named space. Request includes
 * action, body and idempotency_key for mutations. The embedded database owner
 * is the authority; principal is local attribution, never a remote identity. */
antfly_error_code antfly_db_memory_json(antfly_db *db, antfly_slice space, antfly_slice request_json, antfly_buffer *out_json);
antfly_error_code antfly_db_resolve_query_json(antfly_db *db, antfly_slice resolver_name, antfly_slice request_json, antfly_buffer *out_json);
/** Merge fully rendered keys: {"key":"concept/old","target":"concept/new"}.
 * Durable and idempotent. Cycles/redirect replacement are rejected. Drain with
 * antfly_db_run_until_idle to re-resolve existing artifacts and replace mention edges.
 * Promotion-enabled resolvers also reconcile entity documents. Arbitrary application
 * references and manually supplied graph edges are not rewritten.
 * May return ANTFLY_BUSY during replay/promotion; retry with bounded backoff. */
// Merge accepts {from,to,replace?,pin_distinct?}; {key,target} remains supported.
antfly_error_code antfly_db_merge_resolver_keys_json(antfly_db *db, antfly_slice resolver_name, antfly_slice merge_json);
// Durable, idempotent curation; responses include changed, revision and replay sequence.
antfly_error_code antfly_db_unmerge_resolver_key_json(antfly_db *db, antfly_slice resolver_name, antfly_slice request_json, antfly_buffer *out);
// Atomic set edit: {add:{keys?,texts?},remove:{keys?,texts?},expected_revision?}.
antfly_error_code antfly_db_suppress_resolver_keys_json(antfly_db *db, antfly_slice resolver_name, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_unsuppress_resolver_key_json(antfly_db *db, antfly_slice resolver_name, antfly_slice request_json, antfly_buffer *out);
// Empty resolver_name lists active and retired identities with curation state.
antfly_error_code antfly_db_resolver_reviews_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
/** Persistent entity proposal queue. Create is idempotent on action/key/into.
 * List takes {state?,action?,cursor?,limit?}; decisions take {accept,options?,
 * pin_distinct?,actor?,reason?}. Accept commits with per-resolver receipts;
 * complete=false means retry the same decision to resume the fanout. */
antfly_error_code antfly_db_propose_curation_json(antfly_db *db, antfly_slice entity_table, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_list_curation_proposals_json(antfly_db *db, antfly_slice entity_table, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_get_curation_proposal_json(antfly_db *db, antfly_slice entity_table, antfly_slice proposal_id, antfly_buffer *out);
antfly_error_code antfly_db_decide_curation_proposal_json(antfly_db *db, antfly_slice entity_table, antfly_slice proposal_id, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_curate_entity_json(antfly_db *db, antfly_slice entity_table, antfly_slice entity_key, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_entity_merge_json(antfly_db *db, antfly_slice entity_table, antfly_slice entity_key, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_entity_unmerge_json(antfly_db *db, antfly_slice entity_table, antfly_slice entity_key, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_entity_suppress_json(antfly_db *db, antfly_slice entity_table, antfly_slice entity_key, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_entity_unsuppress_json(antfly_db *db, antfly_slice entity_table, antfly_slice entity_key, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_entity_redirects_json(antfly_db *db, antfly_slice entity_table, antfly_slice entity_key, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_resolver_curation_json(antfly_db *db, antfly_slice resolver_name, antfly_buffer *out);

/* Lists active and retired identities, including durable merges. */
antfly_error_code antfly_db_list_resolver_identities_json(antfly_db *db, antfly_buffer *out);
/* Drops a retired identity and its merges; rejects an active identity.
 * Existing resolution artifacts and promoted documents remain. Delete source
 * documents to remove their artifacts; delete canonical rows explicitly only
 * after checking other resolvers/application references.
 * May return ANTFLY_BUSY during replay/promotion; retry with bounded backoff. */
antfly_error_code antfly_db_drop_resolver_identity(antfly_db *db, antfly_slice resolver_name, bool *out_deleted);
/** Set {table,key_template} and choose reset_merges:true (clears inline aliases too,
 * unless an explicit replacement aliases array is supplied) or
 * key_map:[{key,target},...] mapping every inline/durable alias endpoint.
 * A durable fence rejects stale inline namespaces/aliases even after reset.
 * Validates atomically; drain to reconcile resolver-owned artifacts and edges.
 * Application-owned documents/references are not renamed.
 * May return ANTFLY_BUSY during replay/promotion; retry with bounded backoff. */
antfly_error_code antfly_db_set_resolver_namespace_json(antfly_db *db, antfly_slice resolver_name, antfly_slice request_json);

/* Schema admission (add, replaces, delete, namespace changes and identity drop)
 * may return ANTFLY_BUSY before mutation when replay/promotion is active for
 * approximately 100 ms. Retry the identical request with bounded backoff.
 * replaces registers a hidden resumable shadow and returns; the old graph
 * serves until background activation. Identical requests are idempotent.
 * This preserves the old generation's indexed contents; it does not turn an
 * earlier write-only batch receipt into an index-visibility guarantee. Use
 * sync_level:"full_index" when a subsequent graph read must see that batch.
 * Acts as add when the old index is absent. Optional wait:{timeout_ms:N}
 * waits for activation; deadline BUSY leaves the accepted shadow running.
 * Waiting releases admission between work quanta and remains bound to the
 * admitted generation. Cancellation or target-name reuse returns ANTFLY_CANCELLED;
 * a different generation under the same name never completes the original wait.
 * Precondition failures are ANTFLY_REPLACEMENT_FAILED,
 * ANTFLY_REPLACEMENT_PENDING or ANTFLY_REPLACEMENT_CONFIGURATION_MISMATCH.
 * pending_work_stats_json reports progress, retry_count, retry_after_ns and
 * last_error. Consecutive transient failures retry four times with persisted
 * backoff; durable forward progress resets the consecutive budget. A separate
 * lifetime ceiling permits at most 64 retries (total_retry_count/max_total_retries
 * in status). Backward-clock deadlines are clamped to at most 3.2 seconds.
 * ANTFLY_CANCELLED also covers interrupted IO/mutex admission; interruption of
 * a call does not cancel accepted work. Inspect state if completion raced it. */
antfly_error_code antfly_db_add_index_json(antfly_db *db, antfly_slice config_json);
/* May return ANTFLY_BUSY during replay/promotion; retry with bounded backoff. */
antfly_error_code antfly_db_delete_index(antfly_db *db, antfly_slice name, bool *out_deleted);
/** Cancel a running or failed shadow by its new name; idempotent. Leaves the
 * serving index intact and schedules bounded shadow-artifact cleanup. Failed
 * jobs do not retry or pin replay; cancel before registering a fresh attempt.
 * Reusing the name can return ANTFLY_BUSY (IndexArtifactCleanupPending) until
 * cleanup finishes, including after replay has drained. Retry with bounded backoff.
 * delete_index on either name also cancels dependent replacements. */
antfly_error_code antfly_db_cancel_replacement(antfly_db *db, antfly_slice name, bool *out_cancelled);
antfly_error_code antfly_db_list_enrichments_json(antfly_db *db, antfly_buffer *out);
antfly_error_code antfly_db_add_enrichment_json(antfly_db *db, antfly_slice config_json);
antfly_error_code antfly_db_delete_enrichment(
    antfly_db *db,
    antfly_slice kind,
    antfly_slice name,
    bool *out_deleted
);
antfly_error_code antfly_db_scan_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_scan_hashes(
    antfly_db *db,
    antfly_slice request_json,
    antfly_scan_hash_result *out_result
);
antfly_error_code antfly_db_stats_json(antfly_db *db, antfly_buffer *out);
/* An implicit public full-text read on a native Lite writer can wait up
 * to one second for its initial publication, subject to a shorter positive
 * busy timeout. ANTFLY_BUSY indicates that no compatible snapshot was
 * available. Hosted writers must drive maintenance themselves. */
antfly_error_code antfly_db_search_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
/* Database SQL; uses statement/parameters/limit and optional session_id.
 * Logical tables are resolved from the durable database catalog.
 * Always free a nonempty out buffer, including SQL diagnostics on error. */
antfly_error_code antfly_db_sql_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);

/* Local graph catalog. Requests use action=get/list/put/drop, name,
 * definition (labels/relationships), and decimal-string expected_revision.
 * Updates and drops require the current revision. Definitions pin table and
 * graph-index incarnations; dropping/recreating a table does not retarget them.
 * These local entry points reject managed distributed owner handles and
 * protected rows without an authenticated hosted authority. */
antfly_error_code antfly_db_graph_catalog_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
/* Same query/parameters/typed_parameters/limits contract and tagged values as
 * the hosted graph endpoint. Output buffers use antfly_buffer_free. */
antfly_error_code antfly_db_cypher_json(antfly_db *db, antfly_slice graph_name, antfly_slice request_json, antfly_buffer *out);
/* Minimal durable receipt; no staged rows, table names, or execution plans.
 * An unknown outcome must be reconciled here without replaying the write. */
antfly_error_code antfly_db_graph_write_status_json(antfly_db *db, antfly_slice transaction_id, antfly_buffer *out);

/* Logical tables have independent schemas, indexes, and document identities.
 * Dropped table IDs are never reused. The root document table is "default". */
/* Install trusted, process-local authority on a directory database. Options
 * carry database, issuer, file_keyring, optional field_keyring, auth_revision
 * and catalog_epoch. Optional document_limits sets memory_bytes and
 * decryption_bytes for point reads. sql_limits bounds relational SELECTs.
 * Disk spill requires sql_limits.encrypted_spill with directory and max_bytes.
 * Keep the signer secret outside ordinary request data.
 * Publish credential revocations before admitting a new statement. */
antfly_error_code antfly_db_set_protected_table_authority(antfly_db *db, antfly_slice options_json, antfly_slice signing_secret);
antfly_error_code antfly_db_set_protected_table_revisions(antfly_db *db, uint64_t auth_revision, uint64_t catalog_epoch);
antfly_error_code antfly_db_protected_table_policy(antfly_db *db, antfly_slice table_name, antfly_buffer *out_enrollment);
/* For documents, JSON carries the complete document and private_bytes is
 * empty. For relational rows, JSON carries public values. A policy with
 * "field" uses raw column bytes. A relational policy with "fields" uses an
 * AFPC1 frame for private_bytes on put and get. After the five ASCII magic
 * bytes, a put supplies every enrolled column in policy order. A get with
 * per-column decrypt roles returns only authorized entries in that order.
 * Each entry is a one-byte name length, a big-endian uint16 value length,
 * the ASCII column name, and the value bytes. The frame limit is 65536 bytes.
 * Release decrypted buffers with antfly_buffer_free_zero. */
antfly_error_code antfly_db_protected_put(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice row_key, antfly_slice json, antfly_slice private_bytes);
/* Atomically insert/replace and delete distinct keys in a protected document table.
 * A write carries document JSON including the enrolled field. Deletes have empty values. */
antfly_error_code antfly_db_protected_document_batch(antfly_db *db, antfly_slice table_name, antfly_slice proof, const antfly_write_intent *writes, size_t write_count);
/* Apply scalar native document transform operations to this existing key.
 * A null expected_version omits the caller's version precondition. */
antfly_error_code antfly_db_protected_document_patch(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice row_key, antfly_slice operations_json, const uint64_t *expected_version);
/* Read a protected document and its version from the same snapshot. */
antfly_error_code antfly_db_protected_document_get_versioned(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice row_key, bool decrypt, uint64_t *out_version, antfly_buffer *out_json);
antfly_error_code antfly_db_protected_get(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice row_key, bool decrypt, antfly_buffer *out_json, antfly_buffer *out_private_bytes);
antfly_error_code antfly_db_protected_delete(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice row_key);
/* Public columns only, even when the proof also grants decryption. */
antfly_error_code antfly_db_protected_select_json(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice sql, antfly_slice parameters_json, antfly_buffer *out_result);
/* Explicitly admit granted bytea columns in projections and predicates.
 * Values use PostgreSQL hex text. Release the result with antfly_buffer_free_zero. */
antfly_error_code antfly_db_protected_select_decrypted_json(antfly_db *db, antfly_slice table_name, antfly_slice proof, antfly_slice sql, antfly_slice parameters_json, antfly_buffer *out_result);
/* Reauthenticate a named table's active file and field wrapping keys and
 * report their IDs together with the enrolled file and policy IDs.
 * key_dependencies includes file_envelope_sha256 and field_envelope_sha256
 * over the authenticated encoded envelopes, including for retained files. */
antfly_error_code antfly_db_protected_key_dependencies(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_buffer *out_json);
/* Compare the writer's managed table catalog with its local file entries. */
antfly_error_code antfly_db_protected_inventory_files(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_buffer *out_json);
/* Authenticate a retained generation against its signed cutover record and
 * report file and field descriptors. An empty suffix selects the original file. */
antfly_error_code antfly_db_protected_retired_key_dependencies(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice generation_suffix, antfly_buffer *out_json);
/* Verify one recorded predecessor. An empty suffix selects the original file. */
antfly_error_code antfly_db_protected_verify_retired_file(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice generation_suffix);
/* Remove an authenticated predecessor if it is idle. Pass the raw 32-byte
 * envelope digest from the cutover record. A cancelled file rewrap uses
 * an empty digest and the authenticated reservation fence. The JSON result
 * is true if the file was removed and false if the path was already absent. */
antfly_error_code antfly_db_protected_reclaim_retired_file(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice generation_suffix, antfly_slice envelope_sha256, antfly_buffer *out_removed_json);
/* Bound a predecessor action by a positive uint32 timeout_ms. Supply
 * action "verify", "dependencies" or "reclaim" and version (null for the
 * original file or 32 lowercase hex digits). Only reclaim accepts the
 * 64-digit lowercase envelope_sha256. Returns true, dependency JSON or
 * the usual removal boolean. Release the response with antfly_buffer_free. */
antfly_error_code antfly_db_protected_retired_file(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice request_json, antfly_buffer *out_json);
/* Operator-only rotation. request_json specifies scope "file" or "field"
 * and a staged key_id in the corresponding mounted keyring. Retry a file
 * rotation with the same key ID, or pass cancel=true before catalog
 * cutover. Optional timeout_ms is a positive uint32 checked at safe
 * boundaries. Returns a JSON boolean indicating a change. */
antfly_error_code antfly_db_protected_rewrap_key(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice request_json, antfly_buffer *out_changed_json);
/* Advance a bounded, restartable managed field data-key replacement.
 * With stage_only=true, use after_rows=0 on the first copy, then the last
 * acknowledged rows_copied. Keep max_rows (1..256) fixed across retries.
 * A completed stage reports staged_file_id without publishing. To verify
 * the sealed copy or publish it, replace after_rows with verified_successor
 * containing that file_id and rows_copied. Omit stage_only to publish.
 * Optional copy_limits follows antfly_db_protected_stage_plaintext_page.
 * Cancellation accepts timeout_ms only. Retry deferred cleanup with the
 * same operation ID, source and wrapping keys. */
antfly_error_code antfly_db_protected_rekey_field(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice request_json, antfly_buffer *out_progress_json);
/* Offline import from a detached single-table Lite file. Requires the operator
 * secret, a new protected table name and the source SHA-256 in hexadecimal. */
antfly_error_code antfly_db_protected_migrate_plaintext(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice schema_json, antfly_slice source_path, antfly_slice source_sha256, antfly_buffer *out_receipt_json);
/* Verify and reserve the same import without publishing it. */
antfly_error_code antfly_db_protected_stage_plaintext(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice schema_json, antfly_slice source_path, antfly_slice source_sha256, antfly_buffer *out_receipt_json);
/* Pass a fresh 32-character lowercase hex operation_id per bounded import.
 * Copy up to max_rows (1..256) after the last acknowledged after_rows.
 * An exact retry observes the already durable cursor. Only verified=true
 * identifies a closed, checked candidate eligible for publication.
 * Optional copy_limits accepts timeout_ms (1..4294967295, cooperative)
 * and max_batch_bytes (1..2097152 key and ciphertext bytes per batch).
 * Limits may vary on retry, independently of the durable copy window. */
antfly_error_code antfly_db_protected_stage_plaintext_page(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice schema_json, antfly_slice source_path, antfly_slice source_sha256, antfly_slice window_json, antfly_buffer *out_receipt_json);
/* Recheck a verified reservation without opening any plaintext source.
 * Pass table_id, file_id, stage_id, operation_id (nullable), source_sha256,
 * file_sha256 and rows from the pending reservation plus a publish boolean.
 * IDs and digests use lowercase hexadecimal, table_id and rows are integers.
 * Optional timeout_ms bounds the work before atomic publication begins.
 * A missing, incomplete or replaced reservation can never initiate a copy. */
antfly_error_code antfly_db_protected_finish_plaintext(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice schema_json, antfly_slice request_json, antfly_buffer *out_receipt_json);
/* Authenticated migration reservations, including entries awaiting keys. */
antfly_error_code antfly_db_protected_pending_migrations(antfly_db *db, antfly_slice operator_secret, antfly_buffer *out_json);
/* Cancel an incomplete copy by the 32-character hexadecimal candidate ID. Verified jobs cannot be cancelled. */
antfly_error_code antfly_db_protected_cancel_plaintext_copy(antfly_db *db, antfly_slice table_name, antfly_slice operator_secret, antfly_slice file_id);
antfly_error_code antfly_db_create_table_json(antfly_db *db, antfly_slice table_name, antfly_slice schema_json);
/* A table handle supports the document/schema/index/enrichment APIs. Close it
 * with antfly_db_close. Database close invalidates all its table handles. DROP
 * requires its table handles and SQL cursors to be closed first. */
antfly_error_code antfly_db_open_table(antfly_db *db, antfly_slice table_name, antfly_db **out_table);
antfly_error_code antfly_db_drop_table(antfly_db *db, antfly_slice table_name);
antfly_error_code antfly_db_list_tables_json(antfly_db *db, antfly_buffer *out);

/* Context-source dependencies (enrichment `context_sources`).
 * antfly_db_artifact_dependencies_json returns
 * {"freshness":{state,generation,published_generation,version,
 * validated_through,input_fingerprint,rebuild,reasons,...}|null,
 * "subscriptions":n,"versions":[manifest...]} for one document artifact,
 * newest retained lineage manifest first. Freshness (current, stale, failed,
 * pending) is reported separately from rebuild execution state.
 * antfly_db_dependency_impact_json takes
 * {"table","key","revision"?,"traversal":"direct"|"transitive","max_depth","limit"}
 * and returns retained dependent output versions plus live downstream
 * candidates with paths; "complete" is false whenever a budget was reached.
 * A dependency establishes possible impact, not that regenerated bytes differ.
 * antfly_db_refresh_context_dependencies delivers pending change notices,
 * drains due debounced rebuilds, and advances shadow backfill. */
antfly_error_code antfly_db_artifact_dependencies_json(antfly_db *db, antfly_slice doc_key, antfly_slice artifact_name, antfly_buffer *out);
antfly_error_code antfly_db_dependency_impact_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_refresh_context_dependencies(antfly_db *db);

/* Describe binds without executing; returns columns and parameter_types. */
antfly_error_code antfly_db_sql_describe_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);

/* Sessions are connection-local; close abandons staged writes and cursors.
 * BEGIN ISOLATION LEVEL READ COMMITTED is supported, with savepoints.
 * Stronger isolation is rejected. COMMIT uses a durable native decision. */
antfly_error_code antfly_db_sql_session_open(antfly_db *db, uint64_t *out_session);
antfly_error_code antfly_db_sql_session_close(antfly_db *db, uint64_t session);

/* Cursors belong to db. Requests contain statement and parameters. Fetch
 * returns {"result": <SQL result>, "exhausted": bool}. Fetch sizes are 1..4096.
 * Explicit close releases snapshots; database close releases every cursor.
 * Error buffers contain SQLSTATE diagnostics and must also be freed. */
antfly_error_code antfly_db_sql_open_cursor_json(antfly_db *db, antfly_slice request_json, uint64_t *out_cursor, antfly_buffer *out_error);
antfly_error_code antfly_db_sql_fetch_cursor_json(antfly_db *db, uint64_t cursor, uint32_t rows, antfly_buffer *out);
antfly_error_code antfly_db_sql_close_cursor(antfly_db *db, uint64_t cursor);
antfly_error_code antfly_db_search_dense(
    antfly_db *db,
    antfly_slice index_name,
    const float *vector_ptr,
    size_t vector_len,
    uint32_t k,
    uint32_t limit,
    uint32_t offset,
    antfly_packed_dense_search_result *out_result
);
antfly_error_code antfly_db_search_dense_profile(
    antfly_db *db,
    antfly_slice index_name,
    const float *vector_ptr,
    size_t vector_len,
    uint32_t k,
    uint32_t limit,
    uint32_t offset,
    antfly_dense_search_profile *out_profile
);
antfly_error_code antfly_db_search_dense_wire(
    antfly_db *db,
    antfly_slice request_buf,
    antfly_buffer *out
);
antfly_error_code antfly_db_search_dense_wire_profile(
    antfly_db *db,
    antfly_slice request_buf,
    antfly_buffer *out,
    antfly_dense_wire_search_profile *out_profile
);
antfly_error_code antfly_db_search_text_match(
    antfly_db *db,
    antfly_slice index_name,
    antfly_slice field,
    antfly_slice text,
    uint32_t limit,
    uint32_t offset,
    antfly_dense_search_result *out_result
);
antfly_error_code antfly_db_search_text_match_wire(antfly_db *db, antfly_slice request_buf, antfly_buffer *out);
antfly_error_code antfly_db_search_text_term_wire(antfly_db *db, antfly_slice request_buf, antfly_buffer *out);
antfly_error_code antfly_db_search_text_match_phrase_wire(antfly_db *db, antfly_slice request_buf, antfly_buffer *out);
antfly_error_code antfly_db_search_hits_json(
    antfly_db *db,
    antfly_slice request_json,
    antfly_dense_search_result *out_result
);
antfly_error_code antfly_db_aggregate_hits_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_lookup_artifact_json(antfly_db *db, antfly_slice artifact_id_b64, antfly_buffer *out);
antfly_error_code antfly_decode_artifact_id_json(antfly_slice artifact_id_b64, antfly_buffer *out);
antfly_error_code antfly_db_extract_enrichments_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_compute_enrichments_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);

/* `direction` values for antfly_db_get_edges_json and
 * antfly_db_get_neighbors_json. */
#define ANTFLY_GRAPH_DIRECTION_OUT 0u
#define ANTFLY_GRAPH_DIRECTION_IN 1u
#define ANTFLY_GRAPH_DIRECTION_BOTH 2u
antfly_error_code antfly_db_get_edges_json(
    antfly_db *db,
    antfly_slice index_name,
    antfly_slice key,
    antfly_slice edge_type,
    uint8_t direction,
    antfly_buffer *out
);
antfly_error_code antfly_db_traverse_edges_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_execute_graph_queries_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_get_neighbors_json(
    antfly_db *db,
    antfly_slice index_name,
    antfly_slice key,
    antfly_slice edge_type,
    uint8_t direction,
    antfly_buffer *out
);
antfly_error_code antfly_db_find_shortest_path_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_find_k_shortest_paths_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_db_match_pattern_json(antfly_db *db, antfly_slice request_json, antfly_buffer *out);

/*
 * Embedded inference without a database.
 *
 * An antfly_inference handle owns an inference runtime: models load on first
 * use and stay cached until the handle closes. Each call takes the request
 * JSON and returns the response JSON of the matching /ai/v1 route of the
 * Antfly inference HTTP API (see specs/openapi/inference/api.yaml): embed,
 * rerank, chunk, generate, generate/batch, rewrite, decide, extract, read (images, documents, audio),
 * and models. Binary inputs such as images and audio are passed inline, as base64
 * or data: URIs. The _json calls return complete responses: a generate
 * request with "stream": true fails with ANTFLY_INVALID_ARGUMENT; use
 * antfly_inference_generate_stream_json to stream.
 *
 * Every call resets *out, then fills it with the response body whether or
 * not the call succeeds, so a failure carries the runtime's JSON error
 * ({"error": ..., "message": ...}); release it with antfly_buffer_free
 * either way. An HTTP 4xx maps to ANTFLY_INVALID_ARGUMENT, 404 (such as a
 * model that is not installed) to ANTFLY_NOT_FOUND, 429/503/504 and an
 * elapsed call_timeout_ms to ANTFLY_BUSY, and 501 or 507 (the model does not
 * fit the memory budgets) to ANTFLY_UNSUPPORTED.
 *
 * Models are not downloaded automatically; install them with
 * `antfly inference pull <owner/name>` or antfly_inference_pull_json.
 * antfly_inference_open returns ANTFLY_UNSUPPORTED when this build does not
 * link the inference runtime or the runtime cannot start.
 *
 * Models run in the calling process on every backend, including Metal, CUDA,
 * and ONNX. Those backends cannot interrupt a call once it reaches the device
 * or driver: call_timeout_ms and closing the handle take effect only when the
 * call returns, and a driver fault terminates the process. (The antfly server
 * instead runs them in a worker process it can kill and restart.)
 *
 * Handles have the same safety as antfly_db handles: any thread may call
 * concurrently, close waits for in-flight calls, and a closed or foreign
 * handle is rejected with ANTFLY_INVALID_ARGUMENT.
 */
typedef struct antfly_inference antfly_inference;

typedef struct antfly_inference_options {
    uint32_t abi_size;
    /* No flags are defined yet; must be zero. */
    uint32_t flags;
    /* Models directory. Empty uses $ANTFLY_INFERENCE_MODELS_DIR, else
     * ~/.antfly/inference/models. */
    antfly_slice models_dir;
    /* Resource budgets in MiB, 0 meaning automatic; the same knobs as the
     * inference_*_budget_mb fields of antfly_open_options. */
    uint32_t host_budget_mb;
    uint32_t backend_budget_mb;
    uint32_t process_memory_budget_mb;
    uint32_t combined_budget_mb;
    uint32_t kv_budget_mb;
    uint32_t scratch_budget_mb;
    /* Deadline for each call in milliseconds; 0 means none. */
    uint64_t call_timeout_ms;
    uint64_t reserved[8];
} antfly_inference_options;

uint32_t antfly_inference_options_size(void);
antfly_error_code antfly_inference_options_init(antfly_inference_options *options);
/* options may be NULL for defaults. */
antfly_error_code antfly_inference_open(
    const antfly_inference_options *options,
    antfly_inference **out_inference
);
void antfly_inference_close(antfly_inference *inference);

antfly_error_code antfly_inference_embed_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_inference_rerank_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_inference_chunk_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_inference_generate_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
/* Receives one streamed chunk: the JSON of a "chat.completion.chunk", valid
 * only during the call. Return true to continue, false to stop generating. */
typedef bool (*antfly_inference_stream_fn)(void *context, antfly_slice chunk_json);

/*
 * Streams a generate request (the same body as antfly_inference_generate_json;
 * "stream" is set for you). on_chunk is called on the calling thread for each
 * chunk, as the model produces tokens; generation waits for each call to
 * return. Returns ANTFLY_OK once generation
 * finishes, or ANTFLY_CANCELLED when on_chunk returned false. A request
 * rejected before generation starts (such as a missing model) fails as
 * antfly_inference_generate_json does, with the JSON error in *out; a failure
 * mid-stream returns ANTFLY_INTERNAL with {"error": "STREAM_FAILED", ...}.
 */
antfly_error_code antfly_inference_generate_stream_json(
    antfly_inference *inference,
    antfly_slice request_json,
    antfly_inference_stream_fn on_chunk,
    void *chunk_context,
    antfly_buffer *out
);

/* Up to 128 non-streaming generate requests in one call; per-item failures
 * are reported in the response. */
antfly_error_code antfly_inference_generate_batch_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_inference_rewrite_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
/* Named choice, ordinal score, and Boolean questions. Uses DecideRequest and
 * DecideResponse from specs/openapi/inference/api.yaml; no database required. */
antfly_error_code antfly_inference_decide_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_inference_extract_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
antfly_error_code antfly_inference_read_json(antfly_inference *inference, antfly_slice request_json, antfly_buffer *out);
/* The installed models, as returned by GET /ai/v1/models. */
antfly_error_code antfly_inference_list_models_json(antfly_inference *inference, antfly_buffer *out);

/* One report to an antfly_inference_pull_json progress callback. The slices
 * are valid only during the callback. Check abi_size before reading fields
 * added in later versions. */
typedef struct antfly_inference_pull_progress {
    uint32_t abi_size;
    uint32_t reserved0;
    /* The model reference this report is for: one per requested variant, or
     * a companion model the requested one needs (such as the speculative
     * decoding assistant of a Gemma 4 QAT checkpoint), whose files are
     * counted separately. */
    antfly_slice model;
    antfly_slice file;
    uint64_t bytes_downloaded;
    /* 0 when unknown. */
    uint64_t total_bytes;
    uint64_t files_done;
    uint64_t files_total;
    /* The file was already present and verified; nothing was downloaded. */
    bool cached;
} antfly_inference_pull_progress;

/* Return true to continue, false to cancel the pull. */
typedef bool (*antfly_inference_pull_progress_fn)(
    void *context,
    const antfly_inference_pull_progress *progress
);

/*
 * Downloads a model from the Hugging Face Hub into the handle's models
 * directory, like `antfly inference pull`. request_json:
 *
 *   {"model": "owner/name[:variant]",      required
 *    "variants": ["q8_0", ...],             pull model:variant for each
 *    "token": "...",                        private or gated models; default $HF_TOKEN
 *    "tasks": [...], "capabilities": [...], override the model manifest
 *    "projector": "auto" | "none" | "match",
 *    "max_artifact_bytes": N, "max_model_bytes": N}
 *
 * progress (may be NULL) is called on the calling thread as each file
 * starts, every 16 MiB, and as it completes; the download waits for each
 * call to return. Returning false cancels: the call returns ANTFLY_CANCELLED
 * and the model is not installed, even if that was the last report.
 * Completed files stay staged, so pulling the same model again resumes
 * rather than restarts.
 *
 * On success *out is {"models": [...], "models_dir": "..."}; on failure it is
 * {"error": ..., "message": ...}. A model missing from the hub returns
 * ANTFLY_NOT_FOUND, a bad request or a model over the size limits
 * ANTFLY_INVALID_ARGUMENT, and a network or hub failure ANTFLY_BUSY.
 * antfly_inference_close waits for a pull in progress.
 */
antfly_error_code antfly_inference_pull_json(
    antfly_inference *inference,
    antfly_slice request_json,
    antfly_inference_pull_progress_fn progress,
    void *progress_context,
    antfly_buffer *out
);

#ifdef __cplusplus
}
#endif

#endif
