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

//go:build cgo

package embedded

/*
#cgo CFLAGS: -I${SRCDIR}/include
#cgo pkg-config: libantfly
#include "antfly.h"
#include <stdlib.h>

// Streaming AFB import is optional on earlier ABI v3 libraries.
typedef antfly_error_code (*antfly_go_import_fn)(antfly_db *, const char *, antfly_slice);
#if defined(__APPLE__)
#include <dlfcn.h>
// A weak import still requires the symbol in the library at link time
// on Darwin. Resolve against this image and its linked dependencies.
static antfly_go_import_fn antfly_go_lookup_import(void) {
    return (antfly_go_import_fn)dlsym(RTLD_SELF, "antfly_db_import_backup_file");
}
#else
extern antfly_error_code antfly_db_import_backup_file(antfly_db *, const char *, antfly_slice) __attribute__((weak));
static antfly_go_import_fn antfly_go_lookup_import(void) {
    return antfly_db_import_backup_file;
}
#endif
static antfly_error_code antfly_go_db_import_backup_file(antfly_go_import_fn fn, antfly_db *db, const char *path, antfly_slice digest) {
    return fn(db, path, digest);
}
*/
import "C"

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"
)

// SupportedABIVersion is the Antfly C ABI version this binding expects.
const SupportedABIVersion uint32 = 3

// OpenMode controls how an Antfly Lite file is opened.
type OpenMode uint32

const (
	OpenModeWriter     OpenMode = C.ANTFLY_OPEN_MODE_WRITER
	OpenModeReadonly   OpenMode = C.ANTFLY_OPEN_MODE_READONLY
	OpenModeStatusOnly OpenMode = C.ANTFLY_OPEN_MODE_STATUS_ONLY
)

// Storage selects how a database is stored. The zero value is a single-file
// .aflite database.
type Storage uint32

const (
	// StorageLite is a single-file .aflite database.
	StorageLite Storage = iota
	// StorageDirectory is a normal single-node Antfly directory.
	StorageDirectory
)

func (s Storage) cKind() (C.uint32_t, error) {
	switch s {
	case StorageLite:
		return C.ANTFLY_STORAGE_KIND_LITE, nil
	case StorageDirectory:
		return C.ANTFLY_STORAGE_KIND_DIRECTORY, nil
	default:
		return 0, InvalidArgument
	}
}

// Profile selects the Lite runtime profile.
type Profile uint32

const (
	ProfileNative Profile = C.ANTFLY_PROFILE_NATIVE
	ProfileHosted Profile = C.ANTFLY_PROFILE_HOSTED
)

// Inference mode strings returned by Lite status and capabilities.
const (
	InferenceModeCallerSuppliedOrDisabled = C.ANTFLY_INFERENCE_MODE_CALLER_SUPPLIED_OR_DISABLED
	InferenceModeCallerSuppliedArtifacts  = C.ANTFLY_INFERENCE_MODE_CALLER_SUPPLIED_ARTIFACTS
	InferenceModeRemoteProvider           = C.ANTFLY_INFERENCE_MODE_REMOTE_PROVIDER
	InferenceModeLocalEmbedded            = C.ANTFLY_INFERENCE_MODE_LOCAL_EMBEDDED
	InferenceModeManualMaintenance        = C.ANTFLY_INFERENCE_MODE_MANUAL_MAINTENANCE
	InferenceModeDisabledDeferred         = C.ANTFLY_INFERENCE_MODE_DISABLED_DEFERRED
)

// DirectoryKeyring identifies a managed directory primary and the external
// keyring that wraps its data key. Preserve Owner when moving the database.
type DirectoryKeyring struct {
	Owner string
	Path  string
}

// OpenOptions configures OpenWithOptions and CreateWithOptions.
//
// BusyTimeout, like sqlite3_busy_timeout, retries Lite admission while another
// process holds the writer lease or advances the allocator checkpoint. Mutation
// bodies are never replayed by this admission retry. Zero fails immediately with
// Busy. The C ABI takes whole milliseconds.
//
// HostBudgetMB, BackendBudgetMB, CombinedBudgetMB, KVBudgetMB,
// ScratchBudgetMB, and ProcessMemoryBudgetMB are explicit resource-budget
// overrides for the local embedded inference runtime (0 means the embedded
// node's own host-clamped default, not the previous automatic/zero-bytes
// policy -- see antfly's inference_provider.zig default_*_budget_mb
// constants). They are only consulted when LocalRuntimeConfigured is set,
// and mirror the antfly CLI's --inference-host-budget-mb/
// --inference-backend-budget-mb/--inference-combined-budget-mb/
// --inference-kv-budget-mb/--inference-scratch-budget-mb/
// --process-memory-budget-mb flags.
type OpenOptions struct {
	// FileKeyring supplies the wrapping keys for an encrypted Lite database.
	FileKeyring string
	// DirectoryKeyring encrypts the root and named table primaries in StorageDirectory.
	// OpenWithOptions enrolls a fresh directory. Existing stores require their original owner.
	DirectoryKeyring *DirectoryKeyring
	// ModelsDir selects models used by database enrichments. Empty uses default.
	ModelsDir string
	// InferenceConnectionsJSON is an operator-owned map of managed inference connections.
	InferenceConnectionsJSON []byte
	// Storage selects a .aflite file (the default) or a directory. Directory
	// storage is created by opening a missing path; CreateWithOptions only
	// creates .aflite files.
	Storage                   Storage
	Mode                      OpenMode
	Profile                   Profile
	NoSync                    bool
	RemoteProviderConfigured  bool
	LocalRuntimeConfigured    bool
	GeneratedEnrichmentReplay bool
	MapSize                   uint64
	TTLCleanup                *TTLCleanupOptions
	HostBudgetMB              uint32
	BackendBudgetMB           uint32
	CombinedBudgetMB          uint32
	KVBudgetMB                uint32
	ScratchBudgetMB           uint32
	ProcessMemoryBudgetMB     uint32
	BusyTimeout               time.Duration
}

// TTLCleanupOptions configures the optional Lite TTL cleanup runtime.
type TTLCleanupOptions struct {
	Enabled       bool
	LeaseOwned    bool
	OwnerID       string
	LeaseTTLMS    uint64
	IntervalMS    uint64
	BatchSize     uint32
	GracePeriodNS uint64
}

// WriteIntent is a single key/value write or delete in a Lite batch.
type WriteIntent struct {
	Key    string
	Value  []byte
	Delete bool
}

// SyncLevel names the durability/visibility level a batch admits at, matching
// the "sync_level" strings accepted by the JSON batch API and the tag bytes
// antfly_db_batch_wire decodes (see antfly.h).
type SyncLevel string

const (
	SyncPropose     SyncLevel = "propose"
	SyncWrite       SyncLevel = "write"
	SyncFullText    SyncLevel = "full_text"
	SyncEnrichments SyncLevel = "enrichments"
	SyncFullIndex   SyncLevel = "full_index"
)

func (s SyncLevel) wireTag() (byte, error) {
	switch s {
	case SyncPropose:
		return 0, nil
	case SyncWrite:
		return 1, nil
	case SyncFullText:
		return 2, nil
	case SyncEnrichments:
		return 3, nil
	case SyncFullIndex:
		return 4, nil
	default:
		return 0, fmt.Errorf("embedded: unknown sync level %q", string(s))
	}
}

// EncodeBatchWire builds the binary payload BatchWire/antfly_db_batch_wire
// decodes: writes and deletes (from WriteIntent.Delete) plus a sync level,
// length-prefixed and little-endian, matching capi/batch_wire.zig exactly.
// No JSON is produced or parsed, and the server-side decode is zero-copy.
func EncodeBatchWire(writes []WriteIntent, syncLevel SyncLevel) ([]byte, error) {
	return encodeBatchWire(writes, nil, syncLevel, 1)
}

// EncodeBatchWireWithTransforms is EncodeBatchWire in wire version 2, which
// adds transforms: transformsJSON is the JSON batch "transforms" array (with
// per-transform "expected_version", and artifact-seed paths), parsed by the
// same codec as the JSON batch API. A nil or empty transformsJSON encodes no
// transforms.
func EncodeBatchWireWithTransforms(writes []WriteIntent, transformsJSON []byte, syncLevel SyncLevel) ([]byte, error) {
	return encodeBatchWire(writes, transformsJSON, syncLevel, 2)
}

func encodeBatchWire(writes []WriteIntent, transformsJSON []byte, syncLevel SyncLevel, version uint16) ([]byte, error) {
	tag, err := syncLevel.wireTag()
	if err != nil {
		return nil, err
	}
	var writeCount, deleteCount uint32
	var writeSizer, deleteSizer batchWireSizer
	sizer := batchWireSizer{size: 4 + 2 + 1 + 1 + 4 + 4} // magic, version, sync_level, reserved, write_count, delete_count
	for _, w := range writes {
		counter := &writeSizer
		if w.Delete {
			counter = &deleteSizer
		}
		if err := counter.addEntry(); err != nil {
			return nil, err
		}
		if err := sizer.addLength(len(w.Key)); err != nil {
			return nil, err
		}
		if !w.Delete {
			if err := sizer.addLength(len(w.Value)); err != nil {
				return nil, err
			}
		}
	}
	writeCount, deleteCount = uint32(writeSizer.entries), uint32(deleteSizer.entries)

	if version == 2 {
		if err := sizer.addLength(len(transformsJSON)); err != nil {
			return nil, err
		}
	}
	buf := make([]byte, sizer.size)
	cursor := 0
	putU32 := func(v uint32) {
		binary.LittleEndian.PutUint32(buf[cursor:], v)
		cursor += 4
	}
	putU16 := func(v uint16) {
		binary.LittleEndian.PutUint16(buf[cursor:], v)
		cursor += 2
	}
	putBytes := func(b []byte) {
		copy(buf[cursor:], b)
		cursor += len(b)
	}

	putU32(0x41464257) // "AFBW"
	putU16(version)
	buf[cursor] = tag
	cursor++
	buf[cursor] = 0 // reserved
	cursor++
	putU32(writeCount)
	putU32(deleteCount)
	for _, w := range writes {
		if w.Delete {
			continue
		}
		putU32(uint32(len(w.Key)))
		putBytes([]byte(w.Key))
		putU32(uint32(len(w.Value)))
		putBytes(w.Value)
	}
	for _, w := range writes {
		if !w.Delete {
			continue
		}
		putU32(uint32(len(w.Key)))
		putBytes([]byte(w.Key))
	}
	if version == 2 {
		putU32(uint32(len(transformsJSON)))
		putBytes(transformsJSON)
	}
	return buf, nil
}

// DB is an embedded Antfly database handle.
//
// A DB is safe for concurrent use by multiple goroutines, like *sql.DB.
// libantfly runs in serialized threading mode (see ThreadingMode): reads run
// in parallel, writes on one handle queue behind each other instead of
// failing with Busy, and schema or index changes wait for in-flight calls.
// Close waits for in-flight calls to finish; calls made after Close return
// InvalidArgument.
type DB struct {
	// mu is held shared for the duration of every C call and exclusively by
	// Close, so the handle is never freed under an in-flight call.
	mu     sync.RWMutex
	handle unsafe.Pointer
	owner  *DB // Retains the owning database while a table handle is live.
}

// ThreadingSerialized is the only threading mode libantfly provides: any
// goroutine may call any method on a DB concurrently.
const ThreadingSerialized uint32 = C.ANTFLY_THREADING_SERIALIZED

// ThreadingMode reports the loaded libantfly threading contract, like
// sqlite3_threadsafe().
func ThreadingMode() uint32 {
	return uint32(C.antfly_threading_mode())
}

// ABIVersion returns the loaded Antfly C ABI version.
func ABIVersion() uint32 {
	return uint32(C.antfly_abi_version())
}

// OpenOptionsSize returns the loaded C ABI size of antfly_open_options.
func OpenOptionsSize() uint32 {
	return uint32(C.antfly_open_options_size())
}

func compiledOpenOptionsSize() uint32 {
	return uint32(C.sizeof_antfly_open_options)
}

// ValidateABI verifies that the loaded C library matches the header used to
// compile this Go binding.
func ValidateABI() error {
	if got := ABIVersion(); got != SupportedABIVersion {
		return fmt.Errorf("lite: unsupported C ABI version %d, want %d", got, SupportedABIVersion)
	}
	if got, want := OpenOptionsSize(), compiledOpenOptionsSize(); got != want {
		return fmt.Errorf("lite: C ABI open options size %d, compiled header size %d", got, want)
	}
	return nil
}

// LastErrorDetail returns the native validation error for the current OS thread.
// Call immediately after failure while runtime.LockOSThread is held across
// both the operation and this accessor.
func LastErrorDetail() string {
	return C.GoString(C.antfly_last_error_detail())
}

func cABIErrorCodeName(code ErrorCode) string {
	return C.GoString(C.antfly_error_code_name(C.antfly_error_code(code)))
}

func cABIErrorCodeDescription(code ErrorCode) string {
	return C.GoString(C.antfly_error_code_description(C.antfly_error_code(code)))
}

// Open opens an existing native Antfly Lite database file for writing.
func Open(path string) (*DB, error) {
	return OpenWithOptions(path, OpenOptions{
		Mode:    OpenModeWriter,
		Profile: ProfileNative,
	})
}

// Create creates a new native Antfly Lite database file for writing.
func Create(path string) (*DB, error) {
	return CreateWithOptions(path, OpenOptions{
		Mode:    OpenModeWriter,
		Profile: ProfileNative,
	})
}

// OpenReadonly opens an existing Antfly Lite database file read-only.
func OpenReadonly(path string) (*DB, error) {
	return OpenWithOptions(path, OpenOptions{
		Mode:    OpenModeReadonly,
		Profile: ProfileNative,
	})
}

// OpenStatusOnly opens enough of an Antfly Lite database to read status.
func OpenStatusOnly(path string) (*DB, error) {
	return OpenWithOptions(path, OpenOptions{
		Mode:    OpenModeStatusOnly,
		Profile: ProfileNative,
	})
}

// OpenHosted opens an existing Antfly Lite database in hosted/manual
// maintenance mode. In this profile callers drive pending work explicitly with
// RunUntilIdle.
func OpenHosted(path string) (*DB, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := ValidateABI(); err != nil {
		return nil, err
	}

	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))

	var handle *C.antfly_db
	if err := check(C.antfly_lite_open_hosted(cPath, &handle)); err != nil {
		return nil, err
	}
	return newDB(unsafe.Pointer(handle)), nil
}

// CreateHosted creates a new Antfly Lite database in hosted/manual maintenance
// mode. In this profile callers drive pending work explicitly with RunUntilIdle.
func CreateHosted(path string) (*DB, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := ValidateABI(); err != nil {
		return nil, err
	}

	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))

	var handle *C.antfly_db
	if err := check(C.antfly_lite_create_hosted(cPath, &handle)); err != nil {
		return nil, err
	}
	return newDB(unsafe.Pointer(handle)), nil
}

// OpenWithOptions opens a Lite file or directory database using explicit C ABI options.
func OpenWithOptions(path string, opts OpenOptions) (*DB, error) {
	return openWithOptions(path, opts, false)
}

// CreateWithOptions creates an Antfly Lite database using explicit C ABI options.
func CreateWithOptions(path string, opts OpenOptions) (*DB, error) {
	return openWithOptions(path, opts, true)
}

func openWithOptions(path string, opts OpenOptions, create bool) (*DB, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := ValidateABI(); err != nil {
		return nil, err
	}

	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))

	var cOpts C.antfly_open_options
	if err := check(C.antfly_open_options_init(&cOpts)); err != nil {
		return nil, err
	}
	kind, err := opts.Storage.cKind()
	if err != nil {
		return nil, err
	}
	cOpts.storage_kind = kind
	cOpts.open_mode = C.uint32_t(opts.Mode)
	cOpts.profile = C.uint32_t(opts.Profile)
	cOpts.map_size = C.uint64_t(opts.MapSize)
	if opts.NoSync {
		cOpts.flags |= C.ANTFLY_OPEN_FLAG_NO_SYNC
	}
	if opts.RemoteProviderConfigured {
		cOpts.flags |= C.ANTFLY_OPEN_FLAG_REMOTE_PROVIDER_CONFIGURED
	}
	if opts.LocalRuntimeConfigured {
		cOpts.flags |= C.ANTFLY_OPEN_FLAG_LOCAL_RUNTIME_CONFIGURED
	}
	if opts.ModelsDir != "" {
		directory := C.CBytes([]byte(opts.ModelsDir))
		defer C.free(directory)
		cOpts.models_dir = C.antfly_slice{ptr: (*C.uint8_t)(directory), len: C.size_t(len(opts.ModelsDir))}
	}
	if len(opts.InferenceConnectionsJSON) != 0 {
		connections := C.CBytes(opts.InferenceConnectionsJSON)
		defer C.free(connections)
		cOpts.inference_connections_json = C.antfly_slice{ptr: (*C.uint8_t)(connections), len: C.size_t(len(opts.InferenceConnectionsJSON))}
	}
	cOpts.inference_host_budget_mb = C.uint32_t(opts.HostBudgetMB)
	cOpts.inference_backend_budget_mb = C.uint32_t(opts.BackendBudgetMB)
	cOpts.inference_combined_budget_mb = C.uint32_t(opts.CombinedBudgetMB)
	cOpts.inference_kv_budget_mb = C.uint32_t(opts.KVBudgetMB)
	cOpts.inference_scratch_budget_mb = C.uint32_t(opts.ScratchBudgetMB)
	cOpts.inference_process_memory_budget_mb = C.uint32_t(opts.ProcessMemoryBudgetMB)
	if opts.BusyTimeout > 0 {
		cOpts.busy_timeout_ms = C.uint64_t((opts.BusyTimeout-1)/time.Millisecond + 1)
	}
	if opts.GeneratedEnrichmentReplay {
		cOpts.flags |= C.ANTFLY_OPEN_FLAG_GENERATED_ENRICHMENT_REPLAY
	}
	if opts.TTLCleanup != nil {
		cOpts.flags |= C.ANTFLY_OPEN_FLAG_TTL_CLEANUP
		cOpts.ttl_cleanup_enabled = C.bool(opts.TTLCleanup.Enabled)
		cOpts.ttl_cleanup_lease_owned = C.bool(opts.TTLCleanup.LeaseOwned)
		cOpts.ttl_cleanup_lease_ttl_ms = C.uint64_t(opts.TTLCleanup.LeaseTTLMS)
		cOpts.ttl_cleanup_interval_ms = C.uint64_t(opts.TTLCleanup.IntervalMS)
		cOpts.ttl_cleanup_batch_size = C.uint32_t(opts.TTLCleanup.BatchSize)
		cOpts.ttl_cleanup_grace_period_ns = C.uint64_t(opts.TTLCleanup.GracePeriodNS)
		ownerID, cleanupOwnerID := makeCStringSlice([]byte(opts.TTLCleanup.OwnerID))
		defer cleanupOwnerID()
		cOpts.ttl_cleanup_owner_id = ownerID
	}

	var handle *C.antfly_db
	var code C.antfly_error_code
	if directory := opts.DirectoryKeyring; directory != nil {
		if create || opts.Storage != StorageDirectory || opts.FileKeyring != "" {
			return nil, fmt.Errorf("%w: DirectoryKeyring requires a directory open without FileKeyring", InvalidArgument)
		}
		if strings.IndexByte(directory.Owner, 0) >= 0 || strings.IndexByte(directory.Path, 0) >= 0 || strings.IndexByte(path, 0) >= 0 {
			return nil, fmt.Errorf("%w: directory owner and paths must be NUL-free", InvalidArgument)
		}
		owner := C.CString(directory.Owner)
		defer C.free(unsafe.Pointer(owner))
		ring := C.CString(directory.Path)
		defer C.free(unsafe.Pointer(ring))
		code = C.antfly_db_open_with_keyring(cPath, owner, ring, &cOpts, &handle)
	} else if opts.FileKeyring != "" {
		if strings.IndexByte(opts.FileKeyring, 0) >= 0 || strings.IndexByte(path, 0) >= 0 {
			return nil, fmt.Errorf("invalid encrypted Lite database or keyring path")
		}
		ring := C.CString(opts.FileKeyring)
		defer C.free(unsafe.Pointer(ring))
		if create {
			code = C.antfly_lite_create_with_keyring(cPath, ring, &cOpts, &handle)
		} else {
			code = C.antfly_lite_open_with_keyring(cPath, ring, &cOpts, &handle)
		}
	} else if create {
		code = C.antfly_db_create_with_options(cPath, &cOpts, &handle)
	} else {
		code = C.antfly_db_open_with_options(cPath, &cOpts, &handle)
	}
	if err := check(code); err != nil {
		return nil, err
	}
	return newDB(unsafe.Pointer(handle)), nil
}

func newDB(handle unsafe.Pointer) *DB {
	db := &DB{handle: handle}
	runtime.SetFinalizer(db, (*DB).closeFinalizer)
	return db
}

func (db *DB) closeFinalizer() {
	_ = db.Close()
}

// Close releases the embedded database handle, waiting for in-flight calls
// on other goroutines to finish first. It is safe to call more than once and
// concurrently.
func (db *DB) Close() error {
	if db == nil {
		return nil
	}
	db.mu.Lock()
	handle := db.handle
	db.handle = nil
	db.mu.Unlock()
	if handle == nil {
		return nil
	}
	runtime.SetFinalizer(db, nil)
	C.antfly_db_close((*C.antfly_db)(handle))
	return nil
}

// acquire returns the live handle and holds it open until release is called.
// Callers must not call another acquiring method before releasing: a pending
// Close would block the nested acquire and deadlock.
func (db *DB) acquire() (handle unsafe.Pointer, release func(), err error) {
	if db == nil {
		return nil, nil, InvalidArgument
	}
	db.mu.RLock()
	if db.handle == nil {
		db.mu.RUnlock()
		return nil, nil, InvalidArgument
	}
	return db.handle, db.mu.RUnlock, nil
}

// StatusJSON returns a JSON status document for the Lite database.
func (db *DB) StatusJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_status_json((*C.antfly_db)(handle), out)
	})
}

// CapabilitiesJSON returns the database's Lite capability document.
func (db *DB) CapabilitiesJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_capabilities_json((*C.antfly_db)(handle), out)
	})
}

// ReplayGeneratedEnrichmentsJSON replays generated enrichment work from stored
// documents and returns {"replayed":N}.
func (db *DB) ReplayGeneratedEnrichmentsJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_replay_generated_enrichments_json((*C.antfly_db)(handle), out)
	})
}

// Backup returns a portable Antfly backup archive (.afb) of this database,
// which restores or imports into either storage kind.
func (db *DB) Backup() ([]byte, error) {
	return db.exportBackup(nil, false)
}

// BackupJSON exports a portable archive with an explicit optional table scope.
// Default is always included. Full backups never silently omit unavailable tables.
func (db *DB) BackupJSON(options []byte) ([]byte, error) {
	return db.exportBackup(options, true)
}

func (db *DB) exportBackup(options []byte, scoped bool) ([]byte, error) {
	var out C.antfly_buffer
	err := db.withInput(options, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		if scoped {
			return C.antfly_db_backup_json((*C.antfly_db)(handle), input, &out)
		}
		return C.antfly_db_backup((*C.antfly_db)(handle), &out)
	})
	if err != nil {
		return nil, err
	}
	// Even encrypted storage produces plaintext .afb bytes.
	defer C.antfly_buffer_free_zero(&out)
	return append([]byte(nil), unsafe.Slice((*byte)(unsafe.Pointer(out.ptr)), int(out.len))...), nil
}

// BackupToFileJSON streams a plaintext .afb file with the optional table scope
// accepted by BackupJSON. A nil or empty input selects all tables.
func (db *DB) BackupToFileJSON(path string, optionsJSON []byte) error {
	if !strings.HasSuffix(path, ".afb") || strings.IndexByte(path, 0) >= 0 {
		return InvalidArgument
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	return db.withInput(optionsJSON, func(handle unsafe.Pointer, options C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_backup_file((*C.antfly_db)(handle), cPath, options)
	})
}

// BackupEncryptedFile streams a database backup to a new .afe file. optionsJSON
// may be nil or contain the same table selection as BackupJSON.
func (db *DB) BackupEncryptedFile(path, keyring string, optionsJSON []byte) error {
	if strings.IndexByte(path, 0) >= 0 || strings.IndexByte(keyring, 0) >= 0 {
		return InvalidArgument
	}
	cPath, cKey := C.CString(path), C.CString(keyring)
	defer C.free(unsafe.Pointer(cPath))
	defer C.free(unsafe.Pointer(cKey))
	return db.withInput(optionsJSON, func(handle unsafe.Pointer, options C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_backup_encrypted_file((*C.antfly_db)(handle), cPath, cKey, options)
	})
}

// ImportEncryptedFile recovers a .afe database archive into this empty handle.
// The native reader streams into a private destination generation. Pass an
// empty stagingDir for streaming-only restore.
func (db *DB) ImportEncryptedFile(path, keyring, stagingDir string) error {
	return db.importEncryptedFile(path, keyring, stagingDir, nil)
}

// ImportEncryptedFilePinned requires the SHA-256 of the complete .afe file,
// including its key envelope, as 64 hex digits from a trusted inventory.
// A digest mismatch prevents publication into the empty destination.
func (db *DB) ImportEncryptedFilePinned(path, keyring, stagingDir, sourceSHA256 string) error {
	pin, err := archivePin(sourceSHA256)
	if err != nil {
		return err
	}
	return db.importEncryptedFile(path, keyring, stagingDir, pin)
}

func archivePin(sourceSHA256 string) ([]byte, error) {
	if len(sourceSHA256) != 64 {
		return nil, InvalidArgument
	}
	if _, err := hex.DecodeString(sourceSHA256); err != nil {
		return nil, InvalidArgument
	}
	return []byte(sourceSHA256), nil
}

func (db *DB) importEncryptedFile(path, keyring, stagingDir string, pin []byte) error {
	if strings.IndexByte(path, 0) >= 0 || strings.IndexByte(keyring, 0) >= 0 || strings.IndexByte(stagingDir, 0) >= 0 {
		return InvalidArgument
	}
	cPath, cKey, cStage := C.CString(path), C.CString(keyring), C.CString(stagingDir)
	defer C.free(unsafe.Pointer(cPath))
	defer C.free(unsafe.Pointer(cKey))
	defer C.free(unsafe.Pointer(cStage))
	return db.withInput(pin, func(handle unsafe.Pointer, digest C.antfly_slice) C.antfly_error_code {
		if pin != nil {
			return C.antfly_db_import_encrypted_file_pinned((*C.antfly_db)(handle), cPath, cKey, cStage, digest)
		}
		return C.antfly_db_import_encrypted_file((*C.antfly_db)(handle), cPath, cKey, cStage)
	})
}

// ImportBackup imports a portable Antfly backup archive into this empty
// database. OutcomeUnknown means the live handle adopted the imported
// generation, but crash durability could not be confirmed; inspect the handle
// and do not retry automatically.
func (db *DB) ImportBackup(backup []byte) error {
	return db.withInput(backup, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_import_backup((*C.antfly_db)(handle), input)
	})
}

// ImportBackupFile streams a plaintext .afb into this empty, writable database
// under its current storage policy. Older libraries return Unsupported.
// As with ImportBackup, inspect the handle after OutcomeUnknown before retrying.
func (db *DB) ImportBackupFile(path string) error {
	return db.importBackupFile(path, nil)
}

// ImportBackupFilePinned additionally checks a trusted SHA-256 of the entire
// .afb file, including its checksum, as 64 hex digits before publication.
func (db *DB) ImportBackupFilePinned(path, sourceSHA256 string) error {
	pin, err := archivePin(sourceSHA256)
	if err != nil {
		return err
	}
	return db.importBackupFile(path, pin)
}

func (db *DB) importBackupFile(path string, pin []byte) error {
	if !strings.HasSuffix(path, ".afb") || strings.IndexByte(path, 0) >= 0 {
		return InvalidArgument
	}
	// No native call means no current error detail on the calling thread.
	importFile := C.antfly_go_lookup_import()
	if importFile == nil {
		return Unsupported
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	return db.withInput(pin, func(handle unsafe.Pointer, digest C.antfly_slice) C.antfly_error_code {
		return C.antfly_go_db_import_backup_file(importFile, (*C.antfly_db)(handle), cPath, digest)
	})
}

// RestoreOptions configures Restore and RestoreFile.
type RestoreOptions struct {
	// Storage selects the kind of database created at the destination: a
	// .aflite file (the default) or a directory.
	Storage Storage
	// Replace atomically replaces an existing destination.
	Replace bool
}

func restoreCOptions(storage Storage) (C.antfly_open_options, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var cOpts C.antfly_open_options
	if err := check(C.antfly_open_options_init(&cOpts)); err != nil {
		return cOpts, err
	}
	kind, err := storage.cKind()
	if err != nil {
		return cOpts, err
	}
	cOpts.storage_kind = kind
	return cOpts, nil
}

func restoreBackupBytes(path string, backup []byte, opts RestoreOptions) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cOpts, err := restoreCOptions(opts.Storage)
	if err != nil {
		return err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	input := borrowInput(backup)
	defer runtime.KeepAlive(backup)

	var out C.antfly_buffer
	if err := check(C.antfly_restore_backup_json(cPath, &cOpts, input, C.bool(opts.Replace), &out)); err != nil {
		return err
	}
	C.antfly_buffer_free(&out)
	return nil
}

func restoreBackupFile(path, backupPath string, opts RestoreOptions) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cOpts, err := restoreCOptions(opts.Storage)
	if err != nil {
		return err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))
	cBackupPath := C.CString(backupPath)
	defer C.free(unsafe.Pointer(cBackupPath))

	var out C.antfly_buffer
	if err := check(C.antfly_restore_backup_file_json(cPath, &cOpts, cBackupPath, C.bool(opts.Replace), &out)); err != nil {
		return err
	}
	C.antfly_buffer_free(&out)
	return nil
}

// CheckJSON runs Lite integrity checks and returns the JSON result.
func (db *DB) CheckJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_lite_check_json((*C.antfly_db)(handle), out)
	})
}

// CheckFileJSON runs Lite integrity checks for path without opening a database
// handle and returns the JSON result.
func CheckFileJSON(path string) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := ValidateABI(); err != nil {
		return nil, err
	}
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))

	var out C.antfly_buffer
	if err := check(C.antfly_lite_check_file_json(cPath, &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

// VacuumJSON compacts free space and returns the JSON result.
func (db *DB) VacuumJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_lite_vacuum_json((*C.antfly_db)(handle), out)
	})
}

// CompactJSON drains maintenance, compacts indexes, vacuums free space, and
// returns the JSON result.
func (db *DB) CompactJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_lite_compact_json((*C.antfly_db)(handle), out)
	})
}

// CopyStableSnapshotJSON copies a stable Lite snapshot to destPath.
func (db *DB) CopyStableSnapshotJSON(destPath string, replace bool) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if !strings.HasSuffix(destPath, ".aflite") {
		return nil, InvalidArgument
	}
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	cDest := C.CString(destPath)
	defer C.free(unsafe.Pointer(cDest))

	var out C.antfly_buffer
	if err := check(C.antfly_lite_copy_stable_snapshot_json((*C.antfly_db)(handle), cDest, C.bool(replace), &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

// CopyStableSnapshotFileJSON opens srcPath read-only, copies a stable Lite
// snapshot to destPath, and returns the JSON result.
func CopyStableSnapshotFileJSON(srcPath, destPath string, replace bool) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := ValidateABI(); err != nil {
		return nil, err
	}
	cSrc := C.CString(srcPath)
	defer C.free(unsafe.Pointer(cSrc))
	cDest := C.CString(destPath)
	defer C.free(unsafe.Pointer(cDest))

	var out C.antfly_buffer
	if err := check(C.antfly_lite_copy_stable_snapshot_file_json(cSrc, cDest, C.bool(replace), &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

// Batch applies write intents at timestampNS.
func (db *DB) Batch(writes []WriteIntent, timestampNS uint64) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return err
	}
	defer release()
	defer runtime.KeepAlive(db)
	cWrites, cleanup, err := makeCWriteIntents(writes)
	if err != nil {
		return err
	}
	defer cleanup()

	return checkOutcome(C.antfly_db_batch(
		(*C.antfly_db)(handle),
		cWrites,
		C.size_t(len(writes)),
		(*C.antfly_version_predicate)(nil),
		0,
		C.uint64_t(timestampNS),
		0,
	))
}

// BatchJSON applies a public Antfly batch request and returns the JSON result.
// An OutcomeUnknown failure carries an outcome receipt (see OutcomeReceiptOf).
func (db *DB) BatchJSON(request []byte) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, cleanup := makeCStringSlice(request)
	defer cleanup()

	var out C.antfly_buffer
	if err := checkOutcome(C.antfly_db_batch_json((*C.antfly_db)(handle), input, &out)); err != nil {
		C.antfly_buffer_free(&out)
		return nil, err
	}
	return takeBuffer(out), nil
}

// BatchWire applies a batch encoded in the binary wire format documented in
// antfly.h (and capi/batch_wire.zig): writes, deletes and a sync level, with
// no per-field JSON parsing. Build payload with EncodeBatchWire. Returns the
// JSON batch result, same as BatchJSON. An OutcomeUnknown failure carries an
// outcome receipt (see OutcomeReceiptOf).
func (db *DB) BatchWire(payload []byte) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, cleanup := makeCStringSlice(payload)
	defer cleanup()

	var out C.antfly_buffer
	if err := checkOutcome(C.antfly_db_batch_wire((*C.antfly_db)(handle), input, &out)); err != nil {
		C.antfly_buffer_free(&out)
		return nil, err
	}
	return takeBuffer(out), nil
}

// OutcomeReceiptStatus resolves an outcome receipt from an OutcomeUnknown
// batch or autocommit SQL write, on any handle for the same database. It
// returns Stalled while the uncertain commit is not reconciled yet: retry on
// a Lite database; for a directory database, close the issuing handle and
// reopen first.
func (db *DB) OutcomeReceiptStatus(receipt string) (OutcomeReceiptStatus, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return 0, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, cleanup := makeCStringSlice([]byte(receipt))
	defer cleanup()
	var status C.uint8_t
	if err := check(C.antfly_db_outcome_receipt_status((*C.antfly_db)(handle), input, &status)); err != nil {
		return 0, err
	}
	return OutcomeReceiptStatus(status), nil
}

// ForgetOutcomeReceipt removes a resolved receipt's durable marker.
// Afterwards the receipt can no longer be resolved.
func (db *DB) ForgetOutcomeReceipt(receipt string) error {
	return db.withInput([]byte(receipt), func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_outcome_receipt_forget((*C.antfly_db)(handle), input)
	})
}

// LookupJSON returns the JSON lookup result for key.
func (db *DB) LookupJSON(key string) ([]byte, error) {
	return db.withStringInputOutput(key, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_lookup_json((*C.antfly_db)(handle), input, out)
	})
}

// Raw returns the raw stored bytes for key.
func (db *DB) Raw(key string) ([]byte, error) {
	return db.withStringInputOutput(key, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_get_raw((*C.antfly_db)(handle), input, out)
	})
}

// SchemaJSON returns the active schema JSON.
func (db *DB) SchemaJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_get_schema_json((*C.antfly_db)(handle), out)
	})
}

// SetSchemaJSON replaces the active schema JSON.
func (db *DB) SetSchemaJSON(schema []byte) error {
	return db.withInput(schema, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_set_schema_json((*C.antfly_db)(handle), input)
	})
}

// RunUntilIdle drains pending enrichment and index work.
func (db *DB) RunUntilIdle() error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return err
	}
	defer release()
	defer runtime.KeepAlive(db)
	return check(C.antfly_db_run_until_idle((*C.antfly_db)(handle)))
}

// RunUntilIdleJSON drains pending enrichment and index work and returns the
// post-drain pending work stats JSON.
func (db *DB) RunUntilIdleJSON() ([]byte, error) {
	out, err := db.runUntilIdleBuffer()
	return takeIdleBuffer(&out, err)
}

// On failure the caller owns both the native diagnostic and the status.
// Capture the thread-local error before any cleanup can replace it.
func (db *DB) runUntilIdleBuffer() (out C.antfly_buffer, err error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return out, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	err = check(C.antfly_db_run_until_idle_json((*C.antfly_db)(handle), &out))
	return out, err
}

func takeIdleBuffer(out *C.antfly_buffer, err error) ([]byte, error) {
	if err != nil {
		if out.ptr != nil {
			C.antfly_buffer_free(out)
		}
		return nil, err
	}
	return takeBuffer(*out), nil
}

// PendingWorkStatsJSON returns pending index/enrichment work as JSON.
func (db *DB) PendingWorkStatsJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_pending_work_stats_json((*C.antfly_db)(handle), out)
	})
}

// ArtifactOriginCountsJSON returns per-enrichment output counts by origin
// (seeded, generated, external, pending) over at most limit documents from
// fromKey; page with the response's "next" key until it is null.
func (db *DB) ArtifactOriginCountsJSON(fromKey string, limit uint32) ([]byte, error) {
	return db.withStringInputOutput(fromKey, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_artifact_origin_counts_json((*C.antfly_db)(handle), input, C.uint32_t(limit), out)
	})
}

// IndexesJSON returns configured indexes as JSON.
func (db *DB) IndexesJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_list_indexes_json((*C.antfly_db)(handle), out)
	})
}

// RenderResolverKeyJSON renders the durable resolver template and follows key aliases, without writes or ANN search.
func (db *DB) RenderResolverKeyJSON(resolver string, mention []byte) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	input, cleanupInput := makeCStringSlice(mention)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_render_resolver_key_json((*C.antfly_db)(handle), name, input, out)
	})
}

// ResolveQueryJSON extracts text or resolves supplied extraction mentions, including ANN, without writes.
// MemoryJSON executes the native memory service against a named local space.
func (db *DB) MemoryJSON(space string, request []byte) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(space))
	defer cleanup()
	input, cleanupInput := makeCStringSlice(request)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_memory_json((*C.antfly_db)(handle), name, input, out)
	})
}

func (db *DB) ResolveQueryJSON(resolver string, mention []byte) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	input, cleanupInput := makeCStringSlice(mention)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_resolve_query_json((*C.antfly_db)(handle), name, input, out)
	})
}

// MergeResolverKeysJSON persists {"key","target"}; RunUntilIdle re-keys existing resolution edges.
func (db *DB) MergeResolverKeysJSON(resolver string, request []byte) error {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	return db.withInput(request, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_merge_resolver_keys_json((*C.antfly_db)(handle), name, input)
	})
}

// UnmergeResolverKeyJSON undoes a redirect and can pin its former target distinct.
func (db *DB) UnmergeResolverKeyJSON(resolver string, request []byte) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	input, cleanupInput := makeCStringSlice(request)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_unmerge_resolver_key_json((*C.antfly_db)(handle), name, input, out)
	})
}

// SuppressResolverKeysJSON atomically updates runtime key and text suppressions.
func (db *DB) SuppressResolverKeysJSON(resolver string, request []byte) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	input, cleanupInput := makeCStringSlice(request)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_suppress_resolver_keys_json((*C.antfly_db)(handle), name, input, out)
	})
}

// UnsuppressResolverKeyJSON removes runtime suppression while preserving declarative rules.
func (db *DB) UnsuppressResolverKeyJSON(resolver string, request []byte) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	input, cleanupInput := makeCStringSlice(request)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_unsuppress_resolver_key_json((*C.antfly_db)(handle), name, input, out)
	})
}

// ResolverCurationJSON inspects one resolver, or every identity for an empty name.
func (db *DB) ResolverCurationJSON(resolver string) ([]byte, error) {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_resolver_curation_json((*C.antfly_db)(handle), name, out)
	})
}

// ResolverReviewsJSON pages reviews or submits an artifact-bound decision.
func (db *DB) ResolverReviewsJSON(request []byte) ([]byte, error) {
	input, cleanup := makeCStringSlice(request)
	defer cleanup()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_resolver_reviews_json((*C.antfly_db)(handle), input, out)
	})
}

// CurateEntityJSON applies an entity correction to every matching resolver namespace.
func (db *DB) CurateEntityJSON(table, key string, request []byte) ([]byte, error) {
	target, cleanup := makeCStringSlice([]byte(table))
	defer cleanup()
	entity, cleanupKey := makeCStringSlice([]byte(key))
	defer cleanupKey()
	input, cleanupInput := makeCStringSlice(request)
	defer cleanupInput()
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_curate_entity_json((*C.antfly_db)(handle), target, entity, input, out)
	})
}

// ResolverIdentitiesJSON lists active and retired identities, including durable merges.
func (db *DB) ResolverIdentitiesJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_list_resolver_identities_json((*C.antfly_db)(handle), out)
	})
}

// DropResolverIdentity deletes retired identity metadata; artifacts and canonical rows remain.
// Retry on Busy. Delete source documents for artifact cleanup; explicitly delete unused canonical rows.
func (db *DB) DropResolverIdentity(name string) (bool, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return false, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, cleanup := makeCStringSlice([]byte(name))
	defer cleanup()
	var deleted C.bool
	if err := check(C.antfly_db_drop_resolver_identity((*C.antfly_db)(handle), input, &deleted)); err != nil {
		return false, err
	}
	return bool(deleted), nil
}

// SetResolverNamespaceJSON atomically resets or migrates resolver identities; drain afterward.
// Retry the identical request on Busy.
func (db *DB) SetResolverNamespaceJSON(resolver string, request []byte) error {
	name, cleanup := makeCStringSlice([]byte(resolver))
	defer cleanup()
	return db.withInput(request, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_set_resolver_namespace_json((*C.antfly_db)(handle), name, input)
	})
}

// AddIndexJSON adds or replaces an index. Retry the identical request on Busy.
// A graph replaces command registers a resumable background shadow; the old
// index serves until activation. It also works when the old index is absent.
// Optional wait:{timeout_ms:N} waits for activation. Deadline Busy leaves the
// accepted shadow running; PendingWorkStatsJSON reports progress and last error.
func (db *DB) AddIndexJSON(config []byte) error {
	return db.withInput(config, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_add_index_json((*C.antfly_db)(handle), input)
	})
}

// DeleteIndex deletes an index by name and reports whether it existed.
// DeleteIndex retires an index; retry on Busy. Returns whether the index existed.
func (db *DB) DeleteIndex(name string) (bool, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return false, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, cleanup := makeCStringSlice([]byte(name))
	defer cleanup()

	var deleted C.bool
	if err := check(C.antfly_db_delete_index((*C.antfly_db)(handle), input, &deleted)); err != nil {
		return false, err
	}
	return bool(deleted), nil
}

// CancelReplacement cancels a running or failed shadow by its new name.
func (db *DB) CancelReplacement(name string) (bool, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return false, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, cleanup := makeCStringSlice([]byte(name))
	defer cleanup()

	var deleted C.bool
	if err := check(C.antfly_db_cancel_replacement((*C.antfly_db)(handle), input, &deleted)); err != nil {
		return false, err
	}
	return bool(deleted), nil
}

// EnrichmentsJSON returns configured enrichments as JSON.
func (db *DB) EnrichmentsJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_list_enrichments_json((*C.antfly_db)(handle), out)
	})
}

// AddEnrichmentJSON adds an enrichment from its JSON configuration.
func (db *DB) AddEnrichmentJSON(config []byte) error {
	return db.withInput(config, func(handle unsafe.Pointer, input C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_add_enrichment_json((*C.antfly_db)(handle), input)
	})
}

// DeleteEnrichment deletes an enrichment by kind and name and reports whether
// it existed.
func (db *DB) DeleteEnrichment(kind, name string) (bool, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return false, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	cKind, cleanupKind := makeCStringSlice([]byte(kind))
	defer cleanupKind()
	cName, cleanupName := makeCStringSlice([]byte(name))
	defer cleanupName()

	var deleted C.bool
	if err := check(C.antfly_db_delete_enrichment((*C.antfly_db)(handle), cKind, cName, &deleted)); err != nil {
		return false, err
	}
	return bool(deleted), nil
}

// ScanJSON executes a JSON scan request and returns the JSON result.
func (db *DB) ScanJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_scan_json((*C.antfly_db)(handle), input, out)
	})
}

// StatsJSON returns database stats as JSON.
func (db *DB) StatsJSON() ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_stats_json((*C.antfly_db)(handle), out)
	})
}

// SQLJSON executes SQL against the database catalog.
// The request contains statement, parameters and an optional result limit.
// The returned body includes SQLSTATE diagnostics on failure.
func (db *DB) SQLJSON(request []byte) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	input, freeInput := makeCStringSlice(request)
	defer freeInput()
	var out C.antfly_buffer
	code := C.antfly_db_sql_json((*C.antfly_db)(handle), input, &out)
	return takeBuffer(out), checkOutcome(code)
}

// SearchJSON executes a JSON search request and returns the JSON result.
func (db *DB) SearchJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_search_json((*C.antfly_db)(handle), input, out)
	})
}

// DenseSearchWire executes a packed dense-vector wire search request.
func (db *DB) DenseSearchWire(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_search_dense_wire((*C.antfly_db)(handle), input, out)
	})
}

// TextMatchWire executes a packed text-match wire search request.
func (db *DB) TextMatchWire(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_search_text_match_wire((*C.antfly_db)(handle), input, out)
	})
}

// TextTermWire executes a packed text-term wire search request.
func (db *DB) TextTermWire(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_search_text_term_wire((*C.antfly_db)(handle), input, out)
	})
}

// TextMatchPhraseWire executes a packed text-match-phrase wire search request.
func (db *DB) TextMatchPhraseWire(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_search_text_match_phrase_wire((*C.antfly_db)(handle), input, out)
	})
}

// AggregateHitsJSON aggregates hits from a JSON request.
func (db *DB) AggregateHitsJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_aggregate_hits_json((*C.antfly_db)(handle), input, out)
	})
}

// LookupArtifactJSON looks up an artifact by base64 artifact ID.
func (db *DB) LookupArtifactJSON(artifactIDBase64 string) ([]byte, error) {
	return db.withStringInputOutput(artifactIDBase64, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_lookup_artifact_json((*C.antfly_db)(handle), input, out)
	})
}

// DecodeArtifactIDJSON decodes a base64 artifact ID without opening a database.
func DecodeArtifactIDJSON(artifactIDBase64 string) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	input, cleanup := makeCStringSlice([]byte(artifactIDBase64))
	defer cleanup()

	var out C.antfly_buffer
	if err := check(C.antfly_decode_artifact_id_json(input, &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

// ExtractEnrichmentsJSON extracts enrichment outputs for a JSON request.
func (db *DB) ExtractEnrichmentsJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_extract_enrichments_json((*C.antfly_db)(handle), input, out)
	})
}

// ComputeEnrichmentsJSON computes enrichment outputs for a JSON request.
func (db *DB) ComputeEnrichmentsJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_compute_enrichments_json((*C.antfly_db)(handle), input, out)
	})
}

// EdgesJSON returns graph edges for a key from a graph index.
func (db *DB) EdgesJSON(indexName, key, edgeType string, direction uint8) ([]byte, error) {
	return db.graphLookup(indexName, key, edgeType, direction, func(handle unsafe.Pointer, cIndex, cKey, cEdgeType C.antfly_slice, cDirection C.uint8_t, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_get_edges_json((*C.antfly_db)(handle), cIndex, cKey, cEdgeType, cDirection, out)
	})
}

// TraverseEdgesJSON executes a JSON graph traversal request.
func (db *DB) TraverseEdgesJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_traverse_edges_json((*C.antfly_db)(handle), input, out)
	})
}

// ExecuteGraphQueriesJSON executes a batch of JSON graph queries.
func (db *DB) ExecuteGraphQueriesJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_execute_graph_queries_json((*C.antfly_db)(handle), input, out)
	})
}

// NeighborsJSON returns graph neighbors for a key from a graph index.
func (db *DB) NeighborsJSON(indexName, key, edgeType string, direction uint8) ([]byte, error) {
	return db.graphLookup(indexName, key, edgeType, direction, func(handle unsafe.Pointer, cIndex, cKey, cEdgeType C.antfly_slice, cDirection C.uint8_t, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_get_neighbors_json((*C.antfly_db)(handle), cIndex, cKey, cEdgeType, cDirection, out)
	})
}

// FindShortestPathJSON executes a JSON shortest-path graph request.
func (db *DB) FindShortestPathJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_find_shortest_path_json((*C.antfly_db)(handle), input, out)
	})
}

// FindKShortestPathsJSON executes a JSON k-shortest-paths graph request.
func (db *DB) FindKShortestPathsJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_find_k_shortest_paths_json((*C.antfly_db)(handle), input, out)
	})
}

// MatchPatternJSON executes a JSON graph pattern-match request.
func (db *DB) MatchPatternJSON(request []byte) ([]byte, error) {
	return db.withInputOutput(request, func(handle unsafe.Pointer, input C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_match_pattern_json((*C.antfly_db)(handle), input, out)
	})
}

func (db *DB) readBuffer(fn func(unsafe.Pointer, *C.antfly_buffer) C.antfly_error_code) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	var out C.antfly_buffer
	if err := check(fn(handle, &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

func (db *DB) withInput(input []byte, fn func(unsafe.Pointer, C.antfly_slice) C.antfly_error_code) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return err
	}
	defer release()
	defer runtime.KeepAlive(db)
	defer runtime.KeepAlive(input)
	return check(fn(handle, borrowInput(input)))
}

func (db *DB) withInputOutput(input []byte, fn func(unsafe.Pointer, C.antfly_slice, *C.antfly_buffer) C.antfly_error_code) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	cInput, cleanup := makeCStringSlice(input)
	defer cleanup()

	var out C.antfly_buffer
	if err := check(fn(handle, cInput, &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

func (db *DB) withStringInputOutput(input string, fn func(unsafe.Pointer, C.antfly_slice, *C.antfly_buffer) C.antfly_error_code) ([]byte, error) {
	return db.withInputOutput([]byte(input), fn)
}

func (db *DB) graphLookup(indexName, key, edgeType string, direction uint8, fn func(unsafe.Pointer, C.antfly_slice, C.antfly_slice, C.antfly_slice, C.uint8_t, *C.antfly_buffer) C.antfly_error_code) ([]byte, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	handle, release, err := db.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	defer runtime.KeepAlive(db)
	cIndex, cleanupIndex := makeCStringSlice([]byte(indexName))
	defer cleanupIndex()
	cKey, cleanupKey := makeCStringSlice([]byte(key))
	defer cleanupKey()
	cEdgeType, cleanupEdgeType := makeCStringSlice([]byte(edgeType))
	defer cleanupEdgeType()

	var out C.antfly_buffer
	if err := check(fn(handle, cIndex, cKey, cEdgeType, C.uint8_t(direction), &out)); err != nil {
		return nil, err
	}
	return takeBuffer(out), nil
}

// borrowInput passes pointer-free bytes by value for one synchronous cgo
// call. Never store this slice in a native array or retain it after return.
func borrowInput(input []byte) C.antfly_slice {
	if len(input) == 0 {
		return C.antfly_slice{}
	}
	return C.antfly_slice{ptr: (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(input))), len: C.size_t(len(input))}
}

func makeCStringSlice(input []byte) (C.antfly_slice, func()) {
	if len(input) == 0 {
		return C.antfly_slice{}, func() {}
	}
	ptr := C.CBytes(input)
	slice := C.antfly_slice{
		ptr: (*C.uint8_t)(ptr),
		len: C.size_t(len(input)),
	}
	return slice, func() {
		C.free(ptr)
	}
}

func makeCWriteIntents(writes []WriteIntent) (*C.antfly_write_intent, func(), error) {
	if len(writes) == 0 {
		return nil, func() {}, nil
	}
	size := C.size_t(len(writes)) * C.size_t(unsafe.Sizeof(C.antfly_write_intent{}))
	ptr := C.malloc(size)
	if ptr == nil {
		return nil, nil, Internal
	}
	cWrites := unsafe.Slice((*C.antfly_write_intent)(ptr), len(writes))
	cleanups := make([]func(), 0, len(writes)*2)
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
		C.free(ptr)
	}

	for i, write := range writes {
		key, keyCleanup := makeCStringSlice([]byte(write.Key))
		cleanups = append(cleanups, keyCleanup)
		value, valueCleanup := makeCStringSlice(write.Value)
		cleanups = append(cleanups, valueCleanup)
		cWrites[i] = C.antfly_write_intent{
			key:       key,
			value:     value,
			is_delete: C.bool(write.Delete),
		}
	}
	return (*C.antfly_write_intent)(ptr), cleanup, nil
}

func takeBuffer(buffer C.antfly_buffer) []byte {
	defer C.antfly_buffer_free(&buffer)
	if buffer.ptr == nil || buffer.len == 0 {
		return nil
	}
	bytes := unsafe.Slice((*byte)(unsafe.Pointer(buffer.ptr)), int(buffer.len))
	return append([]byte(nil), bytes...)
}

// checkOutcome is check for calls that issue outcome receipts. The receipt is
// read before any other native call on this (locked) thread.
func checkOutcome(code C.antfly_error_code) error {
	if code != C.ANTFLY_OUTCOME_UNKNOWN {
		return check(code)
	}
	receipt := lastOutcomeReceipt()
	return withOutcomeReceipt(check(code), ErrorCode(code), receipt)
}

// lastOutcomeReceipt returns this thread's most recent outcome receipt, or ""
// when the failed call issued none.
func lastOutcomeReceipt() string {
	var out C.antfly_buffer
	if C.antfly_last_error_outcome_receipt(&out) != C.ANTFLY_OK {
		return ""
	}
	return string(takeBuffer(out))
}

func check(code C.antfly_error_code) error {
	if code == C.ANTFLY_OK {
		return nil
	}
	if C.antfly_last_error_code() == code {
		if detail := C.GoString(C.antfly_last_error_detail()); detail != "" {
			return &NativeError{Code: ErrorCode(code), Detail: detail}
		}
	}
	return ErrorCode(code)
}
