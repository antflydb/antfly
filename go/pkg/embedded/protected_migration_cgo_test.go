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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
	if _, err := table.MigratePlaintextJSON(secret, schema, source, wrong); err == nil {
		t.Fatal("changed pin accepted on resume")
	}
	published, err := table.MigratePlaintextJSON(secret, schema, source, sourcePin)
	if err != nil || !bytes.Equal(published, receipt) {
		t.Fatalf("resumed copy changed identity: %v", err)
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
