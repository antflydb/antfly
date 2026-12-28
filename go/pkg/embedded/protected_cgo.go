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
*/
import "C"

import (
	"runtime"
	"unsafe"
)

// ProtectedTable references a named table in a directory DB. It holds no
// grant or native child handle. Each operation checks the current authority
// and the supplied proof, including after revision changes.
type ProtectedTable struct {
	db   *DB
	name string
}

// ProtectedTable returns a reference. PolicyJSON authenticates enrollment.
func (db *DB) ProtectedTable(name string) *ProtectedTable {
	return &ProtectedTable{db: db, name: name}
}

// ConfigureProtectedTables installs a trusted authority on a directory
// database. Keep the signing secret and options outside request data.
// Native code copies the authority. The caller owns and can erase its inputs.
func (db *DB) ConfigureProtectedTables(optionsJSON, signingSecret []byte) error {
	defer runtime.KeepAlive(optionsJSON)
	return db.withInput(signingSecret, func(h unsafe.Pointer, secret C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_set_protected_table_authority((*C.antfly_db)(h), borrowInput(optionsJSON), secret)
	})
}

// SetProtectedTableRevisions publishes current authorization and catalog
// generations. Advance them before admitting statements after revocation.
func (db *DB) SetProtectedTableRevisions(authRevision, catalogEpoch uint64) error {
	return db.withInput(nil, func(h unsafe.Pointer, _ C.antfly_slice) C.antfly_error_code {
		return C.antfly_db_set_protected_table_revisions((*C.antfly_db)(h), C.uint64_t(authRevision), C.uint64_t(catalogEpoch))
	})
}

// PolicyJSON returns the authenticated enrollment and relational schema.
func (t *ProtectedTable) PolicyJSON() ([]byte, error) {
	if t == nil {
		return nil, InvalidArgument
	}
	return t.db.withStringInputOutput(t.name, func(h unsafe.Pointer, name C.antfly_slice, out *C.antfly_buffer) C.antfly_error_code {
		return C.antfly_db_protected_table_policy((*C.antfly_db)(h), name, out)
	})
}

// SelectJSON reads public columns only, even with a decryption grant.
// parametersJSON is a JSON array of positional parameters, or nil.
func (t *ProtectedTable) SelectJSON(proof []byte, sql string, parametersJSON []byte) ([]byte, error) {
	return t.selectJSON(proof, sql, parametersJSON, false)
}

// SelectDecryptedJSON enables granted private columns in projections,
// filters and expressions. Direct bytea values use PostgreSQL hex text.
// The caller owns the plaintext result and should clear it after use.
func (t *ProtectedTable) SelectDecryptedJSON(proof []byte, sql string, parametersJSON []byte) ([]byte, error) {
	return t.selectJSON(proof, sql, parametersJSON, true)
}

func (t *ProtectedTable) selectJSON(proof []byte, sql string, parametersJSON []byte, decrypt bool) ([]byte, error) {
	if parametersJSON == nil {
		parametersJSON = []byte("[]")
	}
	defer runtime.KeepAlive(parametersJSON)
	var out C.antfly_buffer
	err := t.withProof(proof, func(db *C.antfly_db, name, grant C.antfly_slice) C.antfly_error_code {
		stmt, args := borrowInput([]byte(sql)), borrowInput(parametersJSON)
		if decrypt {
			return C.antfly_db_protected_select_decrypted_json(db, name, grant, stmt, args, &out)
		}
		return C.antfly_db_protected_select_json(db, name, grant, stmt, args, &out)
	})
	if err != nil {
		C.antfly_buffer_free_zero(&out)
		return nil, err
	}
	return copyProtectedBuffer(&out)
}

// Copy once into caller-owned memory and erase the native allocation.
func copyProtectedBuffer(out *C.antfly_buffer) ([]byte, error) {
	defer C.antfly_buffer_free_zero(out)
	if out.len == 0 {
		return nil, nil
	}
	if out.ptr == nil || uint64(out.len) > uint64(^uint(0)>>1) {
		return nil, Internal
	}
	return append([]byte(nil), unsafe.Slice((*byte)(unsafe.Pointer(out.ptr)), int(out.len))...), nil
}
