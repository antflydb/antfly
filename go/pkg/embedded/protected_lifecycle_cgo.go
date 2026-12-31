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
#include "antfly.h"

// The retired-file export and staged, timeout-aware rewrap were added together.
// Resolve the export at runtime so older libraries still support calls
// without deadlines. On Darwin use dlsym to avoid a link-time dependency.
typedef antfly_error_code (*antfly_go_retired_file_fn)(antfly_db *, antfly_slice, antfly_slice, antfly_slice, antfly_buffer *);
#if defined(__APPLE__)
#include <dlfcn.h>
static antfly_go_retired_file_fn antfly_go_lookup_retired_file(void) {
    return (antfly_go_retired_file_fn)dlsym(RTLD_SELF, "antfly_db_protected_retired_file");
}
#else
extern antfly_error_code antfly_db_protected_retired_file(antfly_db *, antfly_slice, antfly_slice, antfly_slice, antfly_buffer *) __attribute__((weak));
static antfly_go_retired_file_fn antfly_go_lookup_retired_file(void) {
    return antfly_db_protected_retired_file;
}
#endif
static antfly_error_code antfly_go_retired_file(antfly_go_retired_file_fn fn, antfly_db *db, antfly_slice name, antfly_slice secret, antfly_slice request, antfly_buffer *out) {
    return fn(db, name, secret, request, out);
}
*/
import "C"

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
	"unsafe"
)

// Borrow the operator credential for one synchronous call. Neither a table
// nor a request JSON document holds the secret across retries.
func (t *ProtectedTable) operatorJSON(secret []byte, call func(*C.antfly_db, C.antfly_slice, C.antfly_slice, *C.antfly_buffer) C.antfly_error_code) ([]byte, error) {
	if t == nil {
		return nil, InvalidArgument
	}
	return t.db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return call((*C.antfly_db)(handle), borrowInput([]byte(t.name)), borrowInput(secret), out)
	})
}

// KeyDependenciesJSON reauthenticates the active file and field envelopes
// and reports their key descriptors. Check retired generations separately.
func (t *ProtectedTable) KeyDependenciesJSON(operatorSecret []byte) ([]byte, error) {
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_key_dependencies(db, name, secret, out)
	})
}

// RetiredKeyDependenciesJSON authenticates a retained generation and reports
// its file and field key descriptors in the same format as KeyDependenciesJSON.
// Pass the generation suffix from FileInventoryJSON, or "" for the original file.
func (t *ProtectedTable) RetiredKeyDependenciesJSON(operatorSecret []byte, suffix string) ([]byte, error) {
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_retired_key_dependencies(db, name, secret, borrowInput([]byte(suffix)), out)
	})
}

// FileInventoryJSON compares catalog generations to local files on the writer.
func (t *ProtectedTable) FileInventoryJSON(operatorSecret []byte) ([]byte, error) {
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_inventory_files(db, name, secret, out)
	})
}

// VerifyRetiredFile authenticates a predecessor with its historical keys.
// An empty suffix selects the original generation.
func (t *ProtectedTable) VerifyRetiredFile(operatorSecret []byte, suffix string) error {
	if t == nil {
		return InvalidArgument
	}
	return t.db.withInput(operatorSecret, func(handle unsafe.Pointer, secret C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_verify_retired_file((*C.antfly_db)(handle), borrowInput([]byte(t.name)), secret, borrowInput([]byte(suffix)))
	})
}

// ReclaimRetiredFileJSON removes an idle predecessor using the raw 32-byte
// envelope digest from cutover. Only cancelled rewraps accept an empty digest.
// The JSON boolean is false if the file was already absent.
func (t *ProtectedTable) ReclaimRetiredFileJSON(operatorSecret []byte, suffix string, envelopeSHA256 []byte) ([]byte, error) {
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_reclaim_retired_file(db, name, secret, borrowInput([]byte(suffix)), borrowInput(envelopeSHA256), out)
	})
}

func validLifecycleID(value string) bool {
	return len(value) == 32 && value != strings.Repeat("0", 32) && strings.Trim(value, "0123456789abcdef") == ""
}

func (t *ProtectedTable) retiredFileJSON(operatorSecret []byte, action, suffix string, digest []byte, timeoutMS uint32) ([]byte, error) {
	if t == nil || timeoutMS == 0 || (len(digest) != 0 && (action != "reclaim" || len(digest) != 32)) {
		return nil, InvalidArgument
	}
	var version *string
	if suffix != "" {
		if !validLifecycleID(suffix) {
			return nil, InvalidArgument
		}
		version = &suffix
	}
	call := C.antfly_go_lookup_retired_file()
	if call == nil {
		return nil, Unsupported
	}
	request, err := json.Marshal(struct {
		Action         string  `json:"action"`
		Version        *string `json:"version"`
		TimeoutMS      uint32  `json:"timeout_ms"`
		EnvelopeSHA256 string  `json:"envelope_sha256,omitempty"`
	}{action, version, timeoutMS, hex.EncodeToString(digest)})
	if err != nil {
		return nil, err
	}
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_go_retired_file(call, db, name, secret, borrowInput(request), out)
	})
}

// RetiredKeyDependenciesJSONWithTimeout bounds one historical dependency
// check. Use "" for the original file and a positive timeout in milliseconds.
func (t *ProtectedTable) RetiredKeyDependenciesJSONWithTimeout(operatorSecret []byte, suffix string, timeoutMS uint32) ([]byte, error) {
	return t.retiredFileJSON(operatorSecret, "dependencies", suffix, nil, timeoutMS)
}

// VerifyRetiredFileWithTimeout requires a positive native timeout in
// milliseconds and an affirmative receipt for this predecessor.
func (t *ProtectedTable) VerifyRetiredFileWithTimeout(operatorSecret []byte, suffix string, timeoutMS uint32) error {
	verified, err := t.retiredFileJSON(operatorSecret, "verify", suffix, nil, timeoutMS)
	if err != nil {
		return err
	}
	if !bytes.Equal(bytes.TrimSpace(verified), []byte("true")) {
		return Internal
	}
	return nil
}

// ReclaimRetiredFileJSONWithTimeout bounds one reclaim attempt in milliseconds.
// Retry with the same suffix and raw 32-byte digest. A cancelled file rewrap
// uses an empty digest. An already absent file returns JSON false.
func (t *ProtectedTable) ReclaimRetiredFileJSONWithTimeout(operatorSecret []byte, suffix string, envelopeSHA256 []byte, timeoutMS uint32) ([]byte, error) {
	return t.retiredFileJSON(operatorSecret, "reclaim", suffix, envelopeSHA256, timeoutMS)
}

// Require the paired native export before sending any staged operation.
// Older parsers could otherwise ignore stage_only and publish immediately.
func rewrapNeedsLifecycleSupport(requestJSON []byte) (bool, error) {
	var request struct {
		Scope             string          `json:"scope"`
		Cancel            bool            `json:"cancel"`
		TimeoutMS         json.RawMessage `json:"timeout_ms"`
		OperationID       json.RawMessage `json:"operation_id"`
		StageOnly         bool            `json:"stage_only"`
		MaxFileBytes      json.RawMessage `json:"max_file_bytes"`
		VerifiedSuccessor json.RawMessage `json:"verified_successor"`
	}
	// Apply the native request cap before copying any JSON fields.
	if len(requestJSON) > 4096 || json.Unmarshal(requestJSON, &request) != nil {
		return false, InvalidArgument
	}
	if request.TimeoutMS != nil {
		var ms uint32
		if json.Unmarshal(request.TimeoutMS, &ms) != nil || ms == 0 {
			return false, InvalidArgument
		}
	}
	if request.Cancel && request.Scope != "file" {
		return false, InvalidArgument
	}
	if request.OperationID == nil && !request.StageOnly && request.MaxFileBytes == nil && request.VerifiedSuccessor == nil {
		return request.TimeoutMS != nil, nil
	}
	var id string
	if request.Scope != "file" || json.Unmarshal(request.OperationID, &id) != nil || !validLifecycleID(id) {
		return false, InvalidArgument
	}
	if request.Cancel {
		if request.StageOnly || request.VerifiedSuccessor != nil || request.MaxFileBytes != nil {
			return false, InvalidArgument
		}
		return true, nil
	}
	if request.MaxFileBytes != nil {
		var limit uint64
		if json.Unmarshal(request.MaxFileBytes, &limit) != nil || limit == 0 {
			return false, InvalidArgument
		}
	}
	if request.VerifiedSuccessor != nil {
		var claim map[string]string
		if json.Unmarshal(request.VerifiedSuccessor, &claim) != nil || len(claim) != 2 || !validLifecycleID(claim["version"]) {
			return false, InvalidArgument
		}
		if digest := claim["file_envelope_sha256"]; len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "" {
			return false, InvalidArgument
		}
	} else if !request.StageOnly {
		return false, InvalidArgument
	}
	return true, nil
}

// RewrapKeyJSON changes a wrapping key. Supply scope ("file" or "field")
// and key_id. For staged file rotation, persist a nonzero operation_id of
// 32 lowercase hex digits and set stage_only to true. Supply the exact
// verified_successor version and file_envelope_sha256 from PolicyJSON to
// recheck the candidate or omit stage_only to publish that same candidate.
// To cancel, use the same IDs and cancel=true without stage_only or a claim.
// Staging and verification return JSON true. Completed publication and
// cancellation retries return JSON false.
//
// Optional timeout_ms is a positive uint32. Optional max_file_bytes is a
// positive uint64 for staged copy, verification or publication. Libraries
// without lifecycle support return Unsupported before these calls start.
func (t *ProtectedTable) RewrapKeyJSON(operatorSecret, requestJSON []byte) ([]byte, error) {
	needsSupport, err := rewrapNeedsLifecycleSupport(requestJSON)
	if err != nil {
		return nil, err
	}
	if needsSupport && C.antfly_go_lookup_retired_file() == nil {
		return nil, Unsupported
	}
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_rewrap_key(db, name, secret, borrowInput(requestJSON), out)
	})
}

// RekeyFieldJSON advances a bounded field data-key replacement. Supply
// operation_id, expected_file_id, file_key_id and field_key_id. Keep these
// identities stable across calls. Use max_rows to bound each copy step.
// For retryable staging, set stage_only and after_rows (zero initially,
// then the last acknowledged rows_copied). Retry with unchanged max_rows
// and after_rows. Once staged_file_id appears, omit after_rows and pass
// that ID and rows_copied in verified_successor. Keep stage_only for
// verification or omit it to publish. Optional copy_limits use the same
// timeout_ms and max_batch_bytes as StagePlaintextPageJSON. During cancellation
// only timeout_ms applies. Retry deferred cleanup with the same operation ID.
func (t *ProtectedTable) RekeyFieldJSON(operatorSecret, requestJSON []byte) ([]byte, error) {
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_rekey_field(db, name, secret, borrowInput(requestJSON), out)
	})
}

// StagePlaintextJSON verifies and reserves a new table from a detached
// plaintext Lite file or .afb archive without publishing it. Pass the trusted
// 64-digit SHA-256 hex digest. The receipt includes the candidate file_id.
func (t *ProtectedTable) StagePlaintextJSON(operatorSecret, schemaJSON []byte, sourcePath, sourceSHA256 string) ([]byte, error) {
	return t.importPlaintextJSON(operatorSecret, schemaJSON, sourcePath, sourceSHA256, true)
}

// StagePlaintextPageJSON copies one bounded page without publishing. Use a
// fresh nonzero 32-digit lowercase hex operation_id per import, max_rows
// from 1 to 256 and after_rows from the last receipt's rows (zero initially).
// Retry the same window after a lost reply. Optional copy_limits can specify
// timeout_ms (positive uint32) and max_batch_bytes (1 through 2 MiB).
// Once verified=true, use FinishPlaintextJSON to check or publish that stage.
func (t *ProtectedTable) StagePlaintextPageJSON(operatorSecret, schemaJSON []byte, sourcePath, sourceSHA256 string, windowJSON []byte) ([]byte, error) {
	if len(windowJSON) == 0 || strings.IndexByte(sourcePath, 0) >= 0 {
		return nil, InvalidArgument
	}
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_stage_plaintext_page(db, name, secret, borrowInput(schemaJSON), borrowInput([]byte(sourcePath)), borrowInput([]byte(sourceSHA256)), borrowInput(windowJSON), out)
	})
}

// FinishPlaintextJSON rechecks or publishes one verified reservation without
// opening a source or starting a copy. Use the original schema and the exact
// approved table_id, stage_id, file_id, operation_id (null for an unpaged
// import), source_sha256, file_sha256 and rows from PendingProtectedMigrationsJSON.
// Set publish to false to verify or true to publish. An optional timeout_ms
// must be a positive uint32. The result has the StagePlaintextJSON receipt shape.
func (t *ProtectedTable) FinishPlaintextJSON(operatorSecret, schemaJSON, requestJSON []byte) ([]byte, error) {
	if len(requestJSON) == 0 {
		return nil, InvalidArgument
	}
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_finish_plaintext(db, name, secret, borrowInput(schemaJSON), borrowInput(requestJSON), out)
	})
}

// MigratePlaintextJSON imports and publishes a new table, preserving the
// plaintext source. Use the original schema, path and trusted SHA-256 hex
// digest. For an existing verified stage, use FinishPlaintextJSON to require
// its exact identity and avoid initiating a new import.
func (t *ProtectedTable) MigratePlaintextJSON(operatorSecret, schemaJSON []byte, sourcePath, sourceSHA256 string) ([]byte, error) {
	return t.importPlaintextJSON(operatorSecret, schemaJSON, sourcePath, sourceSHA256, false)
}

func (t *ProtectedTable) importPlaintextJSON(operatorSecret, schemaJSON []byte, sourcePath, sourceSHA256 string, stageOnly bool) ([]byte, error) {
	if strings.IndexByte(sourcePath, 0) >= 0 {
		return nil, InvalidArgument
	}
	return t.operatorJSON(operatorSecret, func(db *C.antfly_db, name, secret C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		schema := borrowInput(schemaJSON)
		path := borrowInput([]byte(sourcePath))
		digest := borrowInput([]byte(sourceSHA256))
		if stageOnly {
			return C.antfly_db_protected_stage_plaintext(db, name, secret, schema, path, digest, out)
		}
		return C.antfly_db_protected_migrate_plaintext(db, name, secret, schema, path, digest, out)
	})
}

// PendingProtectedMigrationsJSON lists unpublished migration reservations,
// including those awaiting keys.
func (db *DB) PendingProtectedMigrationsJSON(operatorSecret []byte) ([]byte, error) {
	return db.readBuffer(func(handle unsafe.Pointer, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_pending_migrations((*C.antfly_db)(handle), borrowInput(operatorSecret), out)
	})
}

// CancelPlaintextCopy cancels an incomplete migration by its 32-digit
// hexadecimal candidate file ID. Verified copies cannot be cancelled.
func (t *ProtectedTable) CancelPlaintextCopy(operatorSecret []byte, fileID string) error {
	if t == nil {
		return InvalidArgument
	}
	return t.db.withInput(operatorSecret, func(handle unsafe.Pointer, secret C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_cancel_plaintext_copy((*C.antfly_db)(handle), borrowInput([]byte(t.name)), secret, borrowInput([]byte(fileID)))
	})
}
