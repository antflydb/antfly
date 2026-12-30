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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Keep the complete uint64 identities and the explicit null operation ID
// when preparing the verification and publication calls from one receipt.
func verifiedMigration(t *testing.T, jobs []byte, operation string) map[string]json.RawMessage {
	t.Helper()
	var pending []map[string]json.RawMessage
	if err := json.Unmarshal(jobs, &pending); err != nil || len(pending) != 1 {
		t.Fatalf("expected exactly one pending migration: %v", err)
	}
	job := pending[0]
	expected := "null"
	if operation != "" {
		expected = `"` + operation + `"`
	}
	if string(job["table"]) != `"reports"` || string(job["state"]) != `"verified"` || string(job["operation_id"]) != expected {
		t.Fatal("unexpected migration identity or state")
	}
	delete(job, "table")
	delete(job, "state")
	job["publish"] = json.RawMessage("false")
	job["timeout_ms"] = json.RawMessage("60000")
	return job
}

func finishMigrationRequest(t *testing.T, job map[string]json.RawMessage) []byte {
	t.Helper()
	request, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func TestProtectedPlaintextMigrationAndHostedRestore(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "input.aflite")
	writer, err := Create(source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = writer.BatchJSON([]byte(`{"inserts":{"record":{"patient":{"notes":"private medical history","visits":2}}}}`)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	digest := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256(raw)
		return hex.EncodeToString(hash[:])
	}
	sourcePin := digest(source)
	cfg, secret := protectedAuthority(t, dir)
	open := func(name string, authorized bool) *DB {
		t.Helper()
		db, err := OpenWithOptions(filepath.Join(dir, name), OpenOptions{Storage: StorageDirectory, Profile: ProfileHosted})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if authorized {
			if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}
	db := open("source", true)
	table := db.ProtectedTable("reports")
	schema := []byte(`{"storage_mode":"protected_document","managed_encryption":{"field":"patient.notes","read_role":"reader","write_role":"writer","decrypt_role":"doctor"}}`)
	wrong := strings.Repeat("0", 64)
	if _, err := table.StagePlaintextJSON(secret, schema, source, wrong); err == nil {
		t.Fatal("wrong pin accepted")
	}
	receipt, err := table.StagePlaintextJSON(secret, schema, source, sourcePin)
	if err != nil {
		t.Fatal(err)
	}
	var staged struct {
		ID string `json:"file_id"`
	}
	if json.Unmarshal(receipt, &staged) != nil || staged.ID == "" {
		t.Fatal("missing staged file ID")
	}
	before, err := db.PendingProtectedMigrationsJSON(secret)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	db = open("source", true)
	table = db.ProtectedTable("reports")
	jobs, err := db.PendingProtectedMigrationsJSON(secret)
	if err != nil || !bytes.Equal(jobs, before) {
		t.Fatalf("migration reservation changed on reopen: %v", err)
	}
	var pending []struct {
		FileID  string `json:"file_id"`
		StageID string `json:"stage_id"`
		Source  string `json:"source_sha256"`
		State   string `json:"state"`
	}
	if err := json.Unmarshal(jobs, &pending); err != nil || len(pending) != 1 {
		t.Fatalf("expected one migration reservation: %v", err)
	}
	job := pending[0]
	if job.FileID != staged.ID || job.Source != sourcePin || job.State != "verified" {
		t.Fatal("wrong staged copy")
	}
	stage, err := hex.DecodeString(job.StageID)
	if err != nil || len(stage) != 16 || hex.EncodeToString(stage) != job.StageID {
		t.Fatal("invalid migration stage ID")
	}
	if err := table.CancelPlaintextCopy(secret, staged.ID); err == nil {
		t.Fatal("cancelled verified candidate")
	}
	approved := verifiedMigration(t, jobs, "")
	missing := maps.Clone(approved)
	delete(missing, "operation_id")
	if _, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, missing)); err == nil {
		t.Fatal("accepted an omitted operation ID in place of the explicit null")
	}
	checked, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, approved))
	if err != nil || !bytes.Equal(checked, receipt) {
		t.Fatalf("verified copy changed during source-free verification: %v", err)
	}
	if _, err := table.MigratePlaintextJSON(secret, schema, source, wrong); err == nil {
		t.Fatal("changed pin accepted on resume")
	}
	published, err := table.MigratePlaintextJSON(secret, schema, source, sourcePin)
	if err != nil || !bytes.Equal(published, receipt) {
		t.Fatalf("resumed copy changed identity: %v", err)
	}
	approved["publish"] = json.RawMessage("true")
	if _, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, approved)); err == nil {
		t.Fatal("accepted a reservation after publication")
	}
	archive := filepath.Join(dir, "transfer.afe")
	transferDir := t.TempDir()
	protectedAuthority(t, transferDir)
	ring := filepath.Join(transferDir, "file_keyring")
	if err := db.BackupEncryptedFile(archive, ring, nil); err != nil {
		t.Fatal(err)
	}
	pin := digest(archive)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(dir, "source")); err != nil {
		t.Fatal(err)
	}
	target := open("target", false)
	if err := target.ImportEncryptedFilePinned(archive, ring, "", pin); err == nil {
		t.Fatal("import without authority")
	}
	if err := target.ConfigureProtectedTables(cfg, secret); err != nil {
		t.Fatal(err)
	}
	if err := target.ImportEncryptedFilePinned(archive, ring, "", wrong); err == nil {
		t.Fatal("untrusted archive imported")
	}
	if err := target.ImportEncryptedFilePinned(archive, ring, "", pin); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{archive, ring} {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	target = open("target", true)
	table = target.ProtectedTable("reports")
	for _, decrypt := range []bool{false, true} {
		proof := protectedProof(t, table, secret, "read", false, "reader", "doctor")
		doc, _, err := table.Get(proof, "record", decrypt)
		if err != nil || !bytes.Contains(doc, []byte("visits")) || bytes.Contains(doc, []byte("private medical history")) != decrypt {
			t.Fatalf("restored visibility decrypt=%v: %v", decrypt, err)
		}
	}
}

func TestProtectedPlaintextPagesResumeAfterReopen(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "input.aflite")
	writer, err := Create(source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	if _, err := writer.BatchJSON([]byte(`{"inserts":{"a":{"notes":"first","n":1},"b":{"notes":"second","n":2},"c":{"notes":"last","n":3}}}`)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	pin := hex.EncodeToString(digest[:])
	cfg, secret := protectedAuthority(t, dir)
	open := func() (*DB, *ProtectedTable) {
		t.Helper()
		db, err := OpenWithOptions(filepath.Join(dir, "target"), OpenOptions{Storage: StorageDirectory})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
			t.Fatal(err)
		}
		return db, db.ProtectedTable("reports")
	}
	db, table := open()
	schema := []byte(`{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"writer","decrypt_role":"doctor"}}`)
	const operation = "1234567890abcdef1234567890abcdef"
	bounded := func(id string, after, limit int, timeout, batch uint32) []byte {
		t.Helper()
		body, err := json.Marshal(map[string]any{
			"operation_id": id, "after_rows": after, "max_rows": limit,
			"copy_limits": map[string]uint32{"timeout_ms": timeout, "max_batch_bytes": batch},
		})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	window := func(id string, after, limit int) []byte {
		return bounded(id, after, limit, 60000, 4096)
	}
	for _, invalid := range [][]byte{
		nil, window(strings.Repeat("0", 32), 0, 1), window(strings.ToUpper(operation), 0, 1),
		window(operation, 0, 257), window(operation, 1, 1),
		bounded(operation, 0, 1, 0, 4096), bounded(operation, 0, 1, 60000, 2<<20+1),
	} {
		if _, err := table.StagePlaintextPageJSON(secret, schema, source, pin, invalid); err == nil {
			t.Fatal("accepted an invalid initial window")
		}
	}
	if _, err := table.StagePlaintextPageJSON(make([]byte, 32), schema, source, pin, window(operation, 0, 1)); err == nil {
		t.Fatal("accepted wrong operator")
	}
	// A valid budget that cannot hold the first row must leave the same
	// operation retryable at offset zero with a larger byte allowance.
	if _, err := table.StagePlaintextPageJSON(secret, schema, source, pin, bounded(operation, 0, 1, 60000, 1)); err == nil {
		t.Fatal("copied a row larger than the batch limit")
	}
	stage := func(after, resumed, rows int, verified bool) string {
		t.Helper()
		receipt, err := table.StagePlaintextPageJSON(secret, schema, source, pin, window(operation, after, 1))
		if err != nil {
			t.Fatal(err)
		}
		var page struct {
			ID       string `json:"file_id"`
			Source   string `json:"source_sha256"`
			Rows     int    `json:"rows"`
			Resumed  int    `json:"resumed_rows"`
			Verified *bool  `json:"verified"`
		}
		if json.Unmarshal(receipt, &page) != nil || len(page.ID) != 32 || page.Source != pin ||
			page.Rows != rows || page.Resumed != resumed || page.Verified == nil || *page.Verified != verified {
			t.Fatalf("unexpected migration progress after %d", after)
		}
		return page.ID
	}
	id := stage(0, 0, 1, false)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, table = open()
	jobs, err := db.PendingProtectedMigrationsJSON(secret)
	if err != nil || !bytes.Contains(jobs, []byte(operation)) || !bytes.Contains(jobs, []byte(`"copying"`)) {
		t.Fatalf("lost bounded migration on reopen: %v", err)
	}
	if _, err := table.MigratePlaintextJSON(secret, schema, source, pin); err == nil {
		t.Fatal("published an unverified prefix")
	}
	if _, err := table.StagePlaintextPageJSON(secret, schema, source, pin, window(strings.Repeat("f", 32), 1, 1)); err == nil {
		t.Fatal("resumed another operation")
	}
	if stage(0, 1, 1, false) != id || stage(1, 1, 2, false) != id || stage(2, 2, 3, true) != id {
		t.Fatal("bounded migration changed candidate")
	}
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	if stage(2, 2, 3, true) != id {
		t.Fatal("verified retry changed candidate")
	}
	jobs, err = db.PendingProtectedMigrationsJSON(secret)
	if err != nil {
		t.Fatal(err)
	}
	approved := verifiedMigration(t, jobs, operation)
	if string(approved["file_id"]) != `"`+id+`"` || string(approved["source_sha256"]) != `"`+pin+`"` || string(approved["rows"]) != "3" {
		t.Fatal("pending stage differs from the copy receipt")
	}
	checked, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, approved))
	if err != nil || !bytes.Contains(checked, []byte(id)) || bytes.Contains(checked, []byte(`"verified"`)) {
		t.Fatalf("expected the unpaged migration receipt: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, table = open()
	if replay, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, approved)); err != nil || !bytes.Equal(replay, checked) {
		t.Fatalf("repeated verification changed the receipt after reopen: %v", err)
	}
	approved["publish"] = json.RawMessage("true")
	if _, err := db.ProtectedTable("other").FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, approved)); err == nil {
		t.Fatal("created a new reservation through finish")
	}
	zeroID := `"` + strings.Repeat("0", 32) + `"`
	zeroDigest := `"` + strings.Repeat("0", 64) + `"`
	for field, changed := range map[string]string{
		"stage_id": zeroID, "file_id": zeroID, "operation_id": "null", "rows": "2", "table_id": "0",
		"source_sha256": zeroDigest, "file_sha256": zeroDigest, "source": `"input.aflite"`,
		"timeout_ms": "0", "publish": "",
	} {
		request := maps.Clone(approved)
		if changed == "" {
			delete(request, field)
		} else {
			request[field] = json.RawMessage(changed)
		}
		if _, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, request)); err == nil {
			t.Fatalf("accepted changed %s during publication", field)
		}
	}
	if current, err := db.PendingProtectedMigrationsJSON(secret); err != nil || !bytes.Equal(current, jobs) {
		t.Fatalf("approval failures changed the reservation: %v", err)
	}
	published, err := table.FinishPlaintextJSON(secret, schema, finishMigrationRequest(t, approved))
	if err != nil || !bytes.Equal(checked, published) {
		t.Fatalf("failed to publish the verified candidate: %v", err)
	}
	proof := protectedProof(t, table, secret, "read", false, "reader", "doctor")
	for key, expected := range map[string]string{"a": "first", "b": "second", "c": "last"} {
		row, _, err := table.Get(proof, key, true)
		var doc struct{ Notes string }
		if err != nil || json.Unmarshal(row, &doc) != nil || doc.Notes != expected {
			t.Fatalf("wrong protected row after retry for %s: %v", key, err)
		}
	}
}

// This fixture was written by the released v0.3.10 arm64 CLI using lite
// export on a closed v7 Lite database. Pin the release bytes independently
// of the package being tested.
func TestProtectedReleasedFieldMigration(t *testing.T) {
	const pin = "1df0e4ef8af9a161d11ee757ee0cebd08b8ddf36068c1bf22fbba5384cf58954"
	source, err := filepath.Abs("testdata/field-v0.3.10.afb")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg, secret := protectedAuthority(t, dir)
	path := filepath.Join(dir, "recovered")
	open := func() *DB {
		t.Helper()
		db, err := OpenWithOptions(path, OpenOptions{Storage: StorageDirectory})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	schema := []byte(`{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"writer","decrypt_role":"decryptor"}}`)
	receipt, err := db.ProtectedTable("reports").MigratePlaintextJSON(secret, schema, source, pin)
	if err != nil || !bytes.Contains(receipt, []byte(pin)) {
		t.Fatalf("release import: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	table := db.ProtectedTable("reports")
	read := protectedProof(t, table, secret, "read", false, "reader")
	allowed := protectedProof(t, table, secret, "read", false, "reader", "decryptor")
	if row, _, err := table.Get(read, "a", false); err != nil || string(row) != `{"count":1}` {
		t.Fatalf("redacted read: %v", err)
	}
	marker := []byte("released-test-value")
	row, _, err := table.Get(allowed, "a", true)
	if err != nil || !bytes.Contains(row, marker) {
		t.Fatalf("authorized read: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := filepath.WalkDir(path, func(name string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		raw, err := os.ReadFile(name)
		if bytes.Contains(raw, marker) {
			t.Fatal("plaintext field retained in migrated directory")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
