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

//go:build cgo && libantfly

package embedded

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func protectedAuthority(t *testing.T, dir string) (options, secret []byte) {
	t.Helper()
	cfg := map[string]any{"database": "main", "issuer": "hospital", "auth_revision": 7, "catalog_epoch": 4}
	for _, name := range []string{"file_keyring", "field_keyring"} {
		path := filepath.Join(dir, name)
		key := make([]byte, 32)
		rand.Read(key)
		ring := `{"active":"key","keys":[{"id":"key","key":"` + hex.EncodeToString(key) + `"}]}`
		if err := os.WriteFile(path, []byte(ring), 0600); err != nil {
			t.Fatal(err)
		}
		cfg[name] = path
	}
	options, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	secret = make([]byte, 32)
	rand.Read(secret)
	return options, secret
}

func protectedProof(t *testing.T, table *ProtectedTable, secret []byte, access string, relational bool, grants ...string) []byte {
	t.Helper()
	return signProtectedProof(t, table, secret, access, relational, 7, nil, grants)
}

func protectedSQLProjection(t *testing.T, table *ProtectedTable, secret []byte, mask uint16, grants ...string) []byte {
	t.Helper()
	return signProtectedProof(t, table, secret, "read", true, 7, &mask, grants)
}

// Zig emits a string for valid UTF-8 and a byte array otherwise.
func protectedPolicyBytes(t *testing.T, value json.RawMessage) []byte {
	t.Helper()
	if len(value) > 0 && value[0] == '"' {
		var raw string
		if err := json.Unmarshal(value, &raw); err != nil {
			t.Fatal(err)
		}
		return []byte(raw)
	}
	var raw []byte
	if err := json.Unmarshal(value, &raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

// Issue grants as an external authority would. Preserve numeric IDs without
// converting them to float64 and bind the proof to this physical enrollment.
func signProtectedProof(t *testing.T, table *ProtectedTable, secret []byte, access string, relational bool, revision uint64, projection *uint16, grants []string, fields ...string) []byte {
	t.Helper()
	enrollment, err := table.PolicyJSON()
	if err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Policy struct {
			ID           json.RawMessage `json:"id"`
			TableID      uint64          `json:"table_id"`
			Table        string          `json:"table"`
			Database     string          `json:"database"`
			Generation   uint64          `json:"generation"`
			CatalogEpoch uint64          `json:"catalog_epoch"`
			Binding      struct {
				Namespace    string `json:"namespace"`
				PhysicalName string `json:"physical_name"`
			} `json:"proof_binding"`
		} `json:"policy"`
	}
	if err := json.Unmarshal(enrollment, &receipt); err != nil {
		t.Fatal(err)
	}
	p := receipt.Policy
	id := protectedPolicyBytes(t, p.ID)
	if len(id) != 16 || p.Binding.Namespace == "" || p.Binding.PhysicalName == "" {
		t.Fatal("missing managed policy identity")
	}
	roles := append([]string{}, grants...)
	sqlRoles := []string{}
	if relational {
		sqlRoles = append(sqlRoles, grants...)
		for i := range roles {
			roles[i] = "$antfly.sql.role:" + roles[i]
		}
	}
	claims := map[string]any{
		"principal": "test-user", "roles": roles, "sql_roles": sqlRoles,
		"auth_revision": revision, "table_id": p.TableID, "table": p.Table,
		"database": p.Database, "policy_generation": p.Generation, "catalog_epoch": p.CatalogEpoch,
		"access": access, "expires": time.Now().Unix() + 25,
	}
	if projection != nil {
		claims["sql_projection"] = *projection
	}
	if len(fields) > 0 {
		claims["document_projection"] = fields
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	body := base64.RawURLEncoding.EncodeToString(payload)
	derived := hmac.New(sha256.New, secret)
	derived.Write([]byte("antfly/row-policy-principal/key/v1"))
	tag := hmac.New(sha256.New, derived.Sum(nil))
	tag.Write([]byte("antfly/managed-policy-principal/v1\x00"))
	tag.Write(id)
	tag.Write([]byte(p.Binding.Namespace + "\x00" + p.Binding.PhysicalName + "\x00hospital\x00" + body))
	return []byte("m1:" + body + ":" + hex.EncodeToString(tag.Sum(nil)))
}

func TestProtectedDocumentGrantsAndVersions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "store")
	cfg, secret := protectedAuthority(t, dir)
	open := func() *DB {
		t.Helper()
		db, err := OpenWithOptions(path, OpenOptions{Storage: StorageDirectory})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
		t.Fatal(err)
	}
	schema := []byte(`{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"writer","decrypt_role":"doctor"}}`)
	if err := db.CreateTableJSON("reports", schema); err != nil {
		t.Fatal(err)
	}
	table := db.ProtectedTable("reports")
	write := protectedProof(t, table, secret, "write", false, "writer")
	read := protectedProof(t, table, secret, "read", false, "reader")
	decrypt := protectedProof(t, table, secret, "read", false, "reader", "doctor")
	doc := []byte(`{"visits":3,"notes":"clinical-marker"}`)
	if err := table.Put(write, "one", doc, nil); err != nil {
		t.Fatal(err)
	}
	if plain, err := db.OpenTable("reports"); err == nil {
		plain.Close()
		t.Fatal("ordinary table handle exposed protected documents")
	}
	if err := table.Batch(write, []WriteIntent{{Key: "two", Value: doc}, {Key: "three", Value: doc}}); err != nil {
		t.Fatal(err)
	}
	if err := table.Batch(write, []WriteIntent{{Key: "two", Delete: true}, {Key: "invalid", Value: []byte(`{"visits":2}`)}}); !errors.Is(err, InvalidArgument) {
		t.Fatalf("invalid batch returned %v", err)
	}
	if got, _, err := table.Get(decrypt, "two", true); err != nil || !bytes.Contains(got, []byte("clinical-marker")) {
		t.Fatalf("failed batch changed protected row, error %v", err)
	}
	if err := table.Batch(write, []WriteIntent{{Key: "three", Delete: true}, {Key: "four", Value: doc}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := table.Get(read, "three", false); !errors.Is(err, NotFound) {
		t.Fatalf("deleted document returned %v", err)
	}
	if _, _, err := table.Get(read, "one", true); !errors.Is(err, InvalidArgument) {
		t.Fatalf("read without decrypt role returned %v", err)
	}
	tampered := bytes.Clone(decrypt)
	last := len(tampered) - 1
	if tampered[last] == '0' {
		tampered[last] = '1'
	} else {
		tampered[last] = '0'
	}
	if _, _, err := table.Get(tampered, "one", true); !errors.Is(err, InvalidArgument) {
		t.Fatalf("tampered proof returned %v", err)
	}
	public, version, err := table.GetVersioned(read, "one", false)
	if err != nil || version == 0 || string(public) != `{"visits":3}` {
		t.Fatalf("unexpected public row or version %d, error %v", version, err)
	}
	patch := []byte(`[{"op":"$inc","path":"visits","value":2},{"op":"$set","path":"notes","value":"replacement-marker"}]`)
	if err := table.Patch(read, "one", patch, nil); err == nil {
		t.Fatal("reader changed document")
	}
	if err := table.Patch(write, "one", patch, &version); err != nil {
		t.Fatal(err)
	}
	if err := table.Patch(write, "one", patch, &version); !errors.Is(err, VersionConflict) {
		t.Fatalf("stale patch returned %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	table = db.ProtectedTable("reports")
	if _, _, err := table.Get(decrypt, "one", true); !errors.Is(err, InvalidArgument) {
		t.Fatalf("read without authority returned %v", err)
	}
	if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
		t.Fatal(err)
	}
	value, next, err := table.GetVersioned(decrypt, "one", true)
	if err != nil || next <= version {
		t.Fatalf("expected successor after reopen, version %d, error %v", next, err)
	}
	var row struct {
		Visits int
		Notes  string
	}
	if err := json.Unmarshal(value, &row); err != nil || row.Visits != 5 || row.Notes != "replacement-marker" {
		t.Fatalf("unexpected recovered document, error %v", err)
	}
	if err := db.SetProtectedTableRevisions(8, 5); err != nil {
		t.Fatal(err)
	}
	if _, _, err := table.Get(decrypt, "one", true); !errors.Is(err, InvalidArgument) {
		t.Fatalf("revoked reader returned %v", err)
	}
	if err := table.Delete(write, "one"); !errors.Is(err, InvalidArgument) {
		t.Fatalf("revoked delete returned %v", err)
	}
	write = signProtectedProof(t, table, secret, "write", false, 8, nil, []string{"writer"})
	read = signProtectedProof(t, table, secret, "read", false, 8, nil, []string{"reader"})
	if got, _, err := table.Get(read, "one", false); err != nil || string(got) != `{"visits":5}` {
		t.Fatalf("unexpected redacted document after renewal, error %v", err)
	}
	if err := table.Delete(write, "one"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := table.Get(read, "one", false); !errors.Is(err, NotFound) {
		t.Fatalf("deleted document returned %v", err)
	}
}

func TestProtectedDocumentSiblingGrants(t *testing.T) {
	dir := t.TempDir()
	cfg, secret := protectedAuthority(t, dir)
	path := filepath.Join(dir, "store")
	db, err := OpenWithOptions(path, OpenOptions{Storage: StorageDirectory})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
		t.Fatal(err)
	}
	schema := []byte(`{"storage_mode":"protected_document","managed_encryption":{"fields":["patient.notes","patient.diagnosis"],"read_role":"reader","write_role":"writer","decrypt_roles":["notes","diagnosis"]}}`)
	if err := db.CreateTableJSON("reports", schema); err != nil {
		t.Fatal(err)
	}
	table := db.ProtectedTable("reports")
	write := protectedProof(t, table, secret, "write", false, "writer")
	if err := table.Put(write, "row", []byte(`{"patient":{"notes":"treatment","diagnosis":"condition","visits":2}}`), nil); err != nil {
		t.Fatal(err)
	}
	notes := protectedProof(t, table, secret, "read", false, "notes", "reader")
	projected := signProtectedProof(t, table, secret, "read", false, 7, nil, []string{"diagnosis", "notes", "reader"}, "patient.*", "-patient.diagnosis")
	for _, proof := range [][]byte{notes, projected} {
		value, version, err := table.GetVersioned(proof, "row", true)
		if err != nil || version == 0 {
			t.Fatalf("versioned read failed, version %d, error %v", version, err)
		}
		var row map[string]map[string]any
		if err := json.Unmarshal(value, &row); err != nil {
			t.Fatal(err)
		}
		patient := row["patient"]
		if len(row) != 1 || len(patient) != 2 || patient["notes"] != "treatment" || patient["visits"] != float64(2) {
			t.Fatal("sibling redaction returned incorrect fields")
		}
	}
	if err := db.SetProtectedTableRevisions(8, 4); err != nil {
		t.Fatal(err)
	}
	if value, _, err := table.GetVersioned(projected, "row", true); !errors.Is(err, InvalidArgument) || len(value) != 0 {
		t.Fatalf("revoked projection returned %d bytes, error %v", len(value), err)
	}
}
