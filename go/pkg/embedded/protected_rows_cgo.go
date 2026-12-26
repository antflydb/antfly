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
#include <stdlib.h>
*/
import "C"

import (
	"runtime"
	"unsafe"
)

// Keep the proof local to one call. Each operation re-enters the native
// authority so changes to the mounted revisions apply to existing tables.
func (t *ProtectedTable) withProof(proof []byte, fn func(*C.antfly_db, C.antfly_slice, C.antfly_slice) C.antfly_error_code) error {
	if t == nil || t.name == "" || len(proof) == 0 {
		return InvalidArgument
	}
	return t.db.withInput(proof, func(handle unsafe.Pointer, token C.antfly_slice) C.antfly_error_code {
		return fn((*C.antfly_db)(handle), borrowInput([]byte(t.name)), token)
	})
}

// Put writes a complete document with nil private bytes, or public relational
// JSON with a separate private value. A single protected column uses raw bytes.
// Multiple columns use the AFPC1 frame in enrollment order (see antfly.h).
func (t *ProtectedTable) Put(proof []byte, rowKey string, valueJSON, private []byte) error {
	defer runtime.KeepAlive(valueJSON)
	defer runtime.KeepAlive(private)
	return t.withProof(proof, func(db *C.antfly_db, name, token C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_put(db, name, token, borrowInput([]byte(rowKey)), borrowInput(valueJSON), borrowInput(private))
	})
}

// Get reads one document or relational row. With decrypt enabled the proof
// must grant access to the requested private fields. Document fields appear
// in valueJSON. Relational bytes use the format described by Put, with only
// granted entries in a multi-column frame. Clear sensitive results after use.
func (t *ProtectedTable) Get(proof []byte, rowKey string, decrypt bool) (valueJSON, private []byte, err error) {
	var row, cells C.antfly_buffer
	err = t.withProof(proof, func(db *C.antfly_db, name, token C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_get(db, name, token, borrowInput([]byte(rowKey)), C.bool(decrypt), &row, &cells)
	})
	if err != nil {
		C.antfly_buffer_free_zero(&row)
		C.antfly_buffer_free_zero(&cells)
		return nil, nil, err
	}
	valueJSON, err = copyProtectedBuffer(&row)
	if err != nil {
		C.antfly_buffer_free_zero(&cells)
		return nil, nil, err
	}
	private, err = copyProtectedBuffer(&cells)
	if err != nil {
		clear(valueJSON)
		return nil, nil, err
	}
	return valueJSON, private, nil
}

// Delete removes a document or relational row under the supplied proof.
func (t *ProtectedTable) Delete(proof []byte, rowKey string) error {
	return t.withProof(proof, func(db *C.antfly_db, name, token C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_delete(db, name, token, borrowInput([]byte(rowKey)))
	})
}

// Batch atomically inserts, replaces or deletes distinct document keys.
// Values contain complete document JSON. Deletes require an empty value.
// The native limits are 1024 keys, 256 KiB per document and 16 MiB total.
func (t *ProtectedTable) Batch(proof []byte, writes []WriteIntent) error {
	// Bound the copies before allocating native write intents.
	if len(writes) == 0 || len(writes) > 1024 {
		return InvalidArgument
	}
	remaining := 16 << 20
	for _, write := range writes {
		if write.Delete && len(write.Value) != 0 || len(write.Value) > 256<<10 || len(write.Key) > remaining {
			return InvalidArgument
		}
		remaining -= len(write.Key)
		if len(write.Value) > remaining {
			return InvalidArgument
		}
		remaining -= len(write.Value)
	}
	// Use one bounded allocation for the descriptors and their payloads.
	// No Go pointer is stored in the C array. Erase even on rejected writes.
	return t.withProof(proof, func(db *C.antfly_db, name, token C.antfly_slice) C.antfly_error_code {
		header := len(writes) * int(unsafe.Sizeof(C.antfly_write_intent{}))
		size := header + ((16 << 20) - remaining)
		base := C.malloc(C.size_t(size))
		defer C.free(base)
		slab := unsafe.Slice((*byte)(base), size)
		defer clear(slab)
		intents := unsafe.Slice((*C.antfly_write_intent)(base), len(writes))
		offset := header
		region := func(n int) C.antfly_slice {
			if n == 0 {
				return C.antfly_slice{}
			}
			return C.antfly_slice{ptr: (*C.uint8_t)(unsafe.Add(base, offset)), len: C.size_t(n)}
		}
		for i, w := range writes {
			key := region(len(w.Key))
			offset += copy(slab[offset:], w.Key)
			value := region(len(w.Value))
			offset += copy(slab[offset:], w.Value)
			intents[i] = C.antfly_write_intent{key: key, value: value, is_delete: C.bool(w.Delete)}
		}
		return C.antfly_db_protected_document_batch(db, name, token, &intents[0], C.size_t(len(writes)))
	})
}

// Patch applies scalar transforms to an existing document. Pass the version
// from GetVersioned to reject a concurrent change, or nil to omit the check.
func (t *ProtectedTable) Patch(proof []byte, rowKey string, operationsJSON []byte, expectedVersion *uint64) error {
	defer runtime.KeepAlive(operationsJSON)
	var expected *C.uint64_t
	if expectedVersion != nil {
		version := C.uint64_t(*expectedVersion)
		expected = &version
	}
	return t.withProof(proof, func(db *C.antfly_db, name, token C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_document_patch(db, name, token, borrowInput([]byte(rowKey)), borrowInput(operationsJSON), expected)
	})
}

// GetVersioned reads a document and its version from one snapshot. Decrypted
// fields require the corresponding grant. Clear sensitive results after use.
func (t *ProtectedTable) GetVersioned(proof []byte, rowKey string, decrypt bool) (valueJSON []byte, version uint64, err error) {
	var out C.antfly_buffer
	var current C.uint64_t
	err = t.withProof(proof, func(db *C.antfly_db, name, token C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_protected_document_get_versioned(db, name, token, borrowInput([]byte(rowKey)), C.bool(decrypt), &current, &out)
	})
	if err != nil {
		C.antfly_buffer_free_zero(&out)
		return nil, 0, err
	}
	valueJSON, err = copyProtectedBuffer(&out)
	if err != nil {
		return nil, 0, err
	}
	return valueJSON, uint64(current), nil
}
