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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProtectedColumnFrame(t *testing.T) {
	p := protectedColumns{Fields: []string{"a", "b"}}
	cells := map[string][]byte{"a": {}, "b": make([]byte, columnLimit-len(columnMagic)-8)}
	frame, err := p.encode(cells)
	if err != nil || len(frame) != columnLimit {
		t.Fatalf("frame size %d: %v", len(frame), err)
	}
	values, err := p.decode(frame)
	if err != nil || len(values) != 2 || cap(values["a"]) != 0 || !bytes.Equal(cells["b"], values["b"]) {
		t.Fatal("invalid frame round trip")
	}
	cells["b"] = append(cells["b"], 1)
	if _, err := p.encode(cells); err == nil {
		t.Fatal("oversize frame accepted")
	}
	for _, bad := range [][]byte{frame[:4], frame[:7], frame[:len(frame)-1], append(frame[:9:9], frame[5:9]...), []byte("AFPC1\x01\x00\x00x"), []byte("AFPC1\x01\x00\x00b\x01\x00\x00a")} {
		if _, err := p.decode(bad); err == nil {
			t.Fatal("invalid private column frame accepted")
		}
	}
}

func TestProtectedSQLColumnGrants(t *testing.T) {
	dir := t.TempDir()
	options, secret := protectedAuthority(t, dir)
	db, err := OpenWithOptions(filepath.Join(dir, "db"), OpenOptions{Storage: StorageDirectory})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ConfigureProtectedTables(options, secret); err != nil {
		t.Fatal(err)
	}
	reader, writer, attachment, notes := strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32), strings.Repeat("4", 32)
	policy := fmt.Sprintf(`{"fields":["attachment","notes"],"read_role":"%s","write_role":"%s","decrypt_roles":["%s","%s"]}`, reader, writer, attachment, notes)
	stmt := "CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL, attachment BYTEA NOT NULL) WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='" + policy + "')"
	req, _ := json.Marshal(map[string]string{"statement": stmt})
	if _, err := db.SQLJSON(req); err != nil {
		t.Fatal(err)
	}
	table := db.ProtectedTable("reports")
	write := protectedProof(t, table, secret, "write", true, writer)
	read := protectedProof(t, table, secret, "read", true, reader)
	notesOnly := protectedProof(t, table, secret, "read", true, reader, notes)
	first := protectedSQLProjection(t, table, secret, 1, reader, attachment, notes)
	data := []byte{0, 255, 32}
	public := []byte(`{"visits":4}`)
	if err := table.PutColumns(write, "item", public, map[string][]byte{"notes": data}); err == nil {
		t.Fatal("accepted incomplete row")
	}
	if err := table.PutColumns(write, "item", public, map[string][]byte{"notes": data, "attachment": nil}); err != nil {
		t.Fatal(err)
	}
	if _, cells, err := table.GetColumns(read, "item", false); err != nil || cells != nil {
		t.Fatalf("public read: %v", err)
	}
	if _, cells, err := table.GetColumns(notesOnly, "item", true); err != nil || len(cells) != 1 || !bytes.Equal(cells["notes"], data) {
		t.Fatalf("notes projection: %v", err)
	}
	if _, cells, err := table.GetColumns(first, "item", true); err != nil || len(cells) != 1 || cells["attachment"] == nil || len(cells["attachment"]) != 0 {
		t.Fatalf("empty attachment: %v", err)
	}
	if result, err := table.SelectJSON(notesOnly, "SELECT * FROM reports", nil); err != nil || bytes.Contains(result, []byte("notes")) || bytes.Contains(result, []byte("attachment")) {
		t.Fatalf("public columns: %v", err)
	}
	const query = "SELECT notes, octet_length(notes) FROM reports WHERE visits=$1"
	params := []byte("[4]")
	if _, err := table.SelectJSON(notesOnly, query, params); err == nil {
		t.Fatal("public SQL admitted private column")
	}
	for _, grant := range [][]byte{read, first} {
		if _, err := table.SelectDecryptedJSON(grant, "SELECT visits FROM reports WHERE octet_length(notes)>0", nil); err == nil {
			t.Fatal("private predicate admitted")
		}
	}
	result, err := table.SelectDecryptedJSON(notesOnly, query, params)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(result)
	var got struct{ Rows [][]string }
	if json.Unmarshal(result, &got) != nil || len(got.Rows) != 1 || len(got.Rows[0]) != 2 || got.Rows[0][0] != `\x00ff20` || got.Rows[0][1] != "3" {
		t.Fatal("unexpected private query result")
	}
	if err := db.SetProtectedTableRevisions(8, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := table.SelectDecryptedJSON(notesOnly, query, params); err == nil {
		t.Fatal("revoked grant admitted")
	}
}

func TestProtectedLifecycleTimeoutValidation(t *testing.T) {
	// These requests must fail before touching a native handle.
	table := &ProtectedTable{}
	for _, value := range []string{"0", "-1", "4294967296", "true", "null", "1.5", `"3"`} {
		request := fmt.Sprintf(`{"scope":"file","key_id":"next","timeout_ms":%s}`, value)
		if _, err := table.RewrapKeyJSON(nil, []byte(request)); err != InvalidArgument {
			t.Errorf("invalid timeout %s produced %v", value, err)
		}
	}
	for _, suffix := range []string{strings.Repeat("0", 32), strings.Repeat("A", 32), strings.Repeat("x", 32), strings.Repeat("a", 31), strings.Repeat("b", 33)} {
		if err := table.VerifyRetiredFileWithTimeout(nil, suffix, 1); err != InvalidArgument {
			t.Errorf("invalid suffix %q produced %v", suffix, err)
		}
	}
	if _, err := table.RetiredKeyDependenciesJSONWithTimeout(nil, "", 0); err != InvalidArgument {
		t.Errorf("zero timeout produced %v", err)
	}
	if _, err := table.ReclaimRetiredFileJSONWithTimeout(nil, "", make([]byte, 31), 1); err != InvalidArgument {
		t.Errorf("short digest produced %v", err)
	}
}

func TestProtectedStagedFileRewrapValidation(t *testing.T) {
	const base = `"scope":"file","key_id":"next"`
	const id = `"operation_id":"0123456789abcdef0123456789abcdef"`
	const claim = `"verified_successor":{"version":"abababababababababababababababab","file_envelope_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
	for _, fields := range []string{
		id + `,"stage_only":true,"max_file_bytes":18446744073709551615`,
		id + `,"cancel":true`,
		id + "," + claim + `,"stage_only":true`,
		id + "," + claim + `,"timeout_ms":10,"max_file_bytes":1`,
	} {
		if gated, err := rewrapNeedsLifecycleSupport([]byte("{" + base + "," + fields + "}")); err != nil || !gated {
			t.Errorf("expected lifecycle support check for %s, got %v, %v", fields, gated, err)
		}
	}
	if gated, err := rewrapNeedsLifecycleSupport([]byte("{" + base + "}")); err != nil || gated {
		t.Fatalf("one-shot rewrap required lifecycle support, got %v, %v", gated, err)
	}
	table := &ProtectedTable{}
	for _, fields := range []string{
		`"stage_only":true`, claim, id, `"max_file_bytes":1`,
		`"operation_id":null,"stage_only":true`,
		`"operation_id":"00000000000000000000000000000000","stage_only":true`,
		`"operation_id":"abcdef","stage_only":true`,
		id + `,"stage_only":true,"max_file_bytes":0`,
		id + `,"stage_only":true,"max_file_bytes":18446744073709551616`,
		id + `,"cancel":true,"max_file_bytes":1`,
		id + `,"cancel":true,"stage_only":true`,
		id + `,"cancel":true,` + claim,
		id + `,"verified_successor":null`,
		id + "," + strings.Replace(claim, "abab", "ABAB", 1),
		id + "," + strings.Replace(claim, "aaaa", "aaa", 1),
		id + "," + strings.Replace(claim, "{", `{"extra":"field",`, 1),
	} {
		if _, err := table.RewrapKeyJSON(nil, []byte("{"+base+","+fields+"}")); err != InvalidArgument {
			t.Errorf("invalid rewrap %s produced %v", fields, err)
		}
	}
	if _, err := table.RewrapKeyJSON(nil, []byte(`{"scope":"field","key_id":"next","stage_only":true,`+id+"}")); err != InvalidArgument {
		t.Errorf("field rewrap admitted staged options, got %v", err)
	}
	if _, err := table.RewrapKeyJSON(nil, []byte(`{"scope":"field","key_id":"next","cancel":true}`)); err != InvalidArgument {
		t.Errorf("field rewrap admitted cancellation, got %v", err)
	}
}

func protectedRotationFixture(t *testing.T, dir string) ([]byte, func() (*DB, *ProtectedTable)) {
	t.Helper()
	cfg, secret := protectedAuthority(t, dir)
	open := func() (*DB, *ProtectedTable) {
		t.Helper()
		db, err := OpenWithOptions(filepath.Join(dir, "db"), OpenOptions{Storage: StorageDirectory})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.ConfigureProtectedTables(cfg, secret); err != nil {
			t.Fatal(err)
		}
		return db, db.ProtectedTable("reports")
	}
	return secret, open
}

func addProtectedRotationKey(t *testing.T, dir, name string) {
	t.Helper()
	path := filepath.Join(dir, name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	rand.Read(key)
	raw = bytes.Replace(raw, []byte("]}"), []byte(`,{"id":"next","key":"`+hex.EncodeToString(key)+`"}]}`), 1)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestProtectedStagedFileRewrap(t *testing.T) {
	for _, mode := range []string{"protected_document", "protected_relational"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			secret, open := protectedRotationFixture(t, dir)
			addProtectedRotationKey(t, dir, "file_keyring")
			db, table := open()
			relational := mode == "protected_relational"
			columns, reader, writer, decryptor := "", "reader", "writer", "doctor"
			row := []byte(`{"visits":1,"notes":"protected"}`)
			var private []byte
			if relational {
				columns = "visits BIGINT NOT NULL, notes BYTEA NOT NULL"
				reader, writer, decryptor = strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32)
				row, private = []byte(`{"visits":1}`), []byte("protected")
			}
			policy := fmt.Sprintf(`{"field":"notes","read_role":"%s","write_role":"%s","decrypt_role":"%s"}`, reader, writer, decryptor)
			stmt := fmt.Sprintf("CREATE TABLE reports(%s) WITH (antfly.storage_mode='%s', antfly.managed_encryption='%s')", columns, mode, policy)
			query, err := json.Marshal(map[string]string{"statement": stmt})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.SQLJSON(query); err != nil {
				t.Fatal(err)
			}
			if err := table.Put(protectedProof(t, table, secret, "write", relational, writer), "one", row, private); err != nil {
				t.Fatal(err)
			}

			cancelled, operation := strings.Repeat("a1", 16), strings.Repeat("b2", 16)
			request := map[string]any{"scope": "file", "key_id": "next", "timeout_ms": 60000}
			rewrap := func(expected string) {
				t.Helper()
				body, err := json.Marshal(request)
				if err != nil {
					t.Fatal(err)
				}
				got, err := table.RewrapKeyJSON(secret, body)
				if expected == "reject" {
					if err == nil {
						t.Fatalf("accepted mismatched request %s", body)
					}
				} else if err != nil || string(got) != expected {
					t.Fatalf("rewrap %s expected %s, got %s, %v", body, expected, got, err)
				}
			}
			request["stage_only"], request["operation_id"] = true, cancelled
			rewrap("true")
			delete(request, "stage_only")
			request["cancel"], request["operation_id"] = true, operation
			rewrap("reject")
			request["operation_id"] = cancelled
			rewrap("true")
			rewrap("false")
			delete(request, "cancel")
			request["stage_only"], request["operation_id"], request["max_file_bytes"] = true, operation, 64<<20
			rewrap("true")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, table = open()
			rewrap("true")
			raw, err := table.PolicyJSON()
			if err != nil {
				t.Fatal(err)
			}
			var enrollment struct {
				Stage struct {
					Operation json.RawMessage `json:"operation_id"`
					Digest    json.RawMessage `json:"verified_envelope_sha256"`
					Successor struct {
						Version json.RawMessage `json:"version"`
					} `json:"successor"`
				} `json:"file_rewrap"`
			}
			if err := json.Unmarshal(raw, &enrollment); err != nil {
				t.Fatal(err)
			}
			stage := enrollment.Stage
			if hex.EncodeToString(protectedPolicyBytes(t, stage.Operation)) != operation {
				t.Fatal("staged rewrap changed operation after reopen")
			}
			claim := map[string]string{"version": hex.EncodeToString(protectedPolicyBytes(t, stage.Successor.Version)), "file_envelope_sha256": strings.Repeat("0", 64)}
			request["verified_successor"] = claim
			rewrap("reject")
			claim["file_envelope_sha256"] = hex.EncodeToString(protectedPolicyBytes(t, stage.Digest))
			rewrap("true")
			delete(request, "stage_only")
			request["max_file_bytes"] = 1
			rewrap("reject")
			request["max_file_bytes"] = 64 << 20
			rewrap("true")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			_, table = open()
			rewrap("false")
			grant := protectedProof(t, table, secret, "read", relational, reader, decryptor)
			public, value, err := table.Get(grant, "one", true)
			if err != nil || (relational && !bytes.Equal(value, private)) || (!relational && !bytes.Contains(public, []byte("protected"))) {
				t.Fatalf("published successor failed protected read, got %v", err)
			}
		})
	}
}

func TestProtectedFieldRotation(t *testing.T) {
	dir := t.TempDir()
	secret, open := protectedRotationFixture(t, dir)
	db, table := open()
	schema := []byte(`{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"writer","decrypt_role":"doctor"}}`)
	if err := db.CreateTableJSON("reports", schema); err != nil {
		t.Fatal(err)
	}
	write := protectedProof(t, table, secret, "write", false, "writer")
	for _, key := range []string{"a", "b", "c"} {
		if err := table.Put(write, key, []byte(`{"notes":"protected","n":1}`), nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := table.KeyDependenciesJSON(make([]byte, 32)); err == nil {
		t.Fatal("wrong operator admitted")
	}
	if _, err := table.RetiredKeyDependenciesJSON(secret, ""); err == nil {
		t.Fatal("active file accepted as a predecessor")
	}
	before, err := table.KeyDependenciesJSON(secret)
	if err != nil {
		t.Fatal(err)
	}
	type digests struct {
		FileHash  string `json:"file_envelope_sha256"`
		FieldHash string `json:"field_envelope_sha256"`
	}
	var current struct {
		ID   string  `json:"file_id"`
		Keys digests `json:"key_dependencies"`
	}
	if json.Unmarshal(before, &current) != nil || current.ID == "" {
		t.Fatal("missing file identity")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"field_keyring", "file_keyring"} {
		addProtectedRotationKey(t, dir, name)
	}
	db, table = open()
	for _, expected := range []string{"true", "false"} {
		changed, err := table.RewrapKeyJSON(secret, []byte(`{"scope":"field","key_id":"next","timeout_ms":60000}`))
		if err != nil || string(changed) != expected {
			t.Fatalf("field rewrap: %v, changed=%s", err, changed)
		}
	}
	if changed, err := table.RewrapKeyJSON(secret, []byte(`{"scope":"field","key_id":"next"}`)); err != nil || string(changed) != "false" {
		t.Fatalf("rewrap retry without timeout: %v, changed=%s", err, changed)
	}
	request := map[string]any{
		"operation_id": "1234567890abcdef1234567890abcdef", "expected_file_id": current.ID,
		"file_key_id": "next", "field_key_id": "next", "max_rows": 1,
	}
	type receipt struct {
		Copied   int    `json:"rows_copied"`
		Complete bool   `json:"complete"`
		ID       string `json:"file_id"`
		StagedID string `json:"staged_file_id"`
	}
	advance := func() (receipt, error) {
		t.Helper()
		body, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		out, err := table.RekeyFieldJSON(secret, body)
		var result receipt
		if err == nil {
			if err := json.Unmarshal(out, &result); err != nil {
				t.Fatal(err)
			}
		}
		return result, err
	}
	limits := map[string]uint32{"timeout_ms": 60000, "max_batch_bytes": 2 << 20}
	request["copy_limits"] = limits
	request["cancel"] = true
	if _, err := advance(); err == nil {
		t.Fatal("accepted copy limits for cancellation")
	}
	delete(request, "cancel")
	request["stage_only"], request["after_rows"] = true, 0
	for _, size := range []uint32{0, 2<<20 + 1, 1} {
		limits["max_batch_bytes"] = size
		if _, err := advance(); err == nil {
			t.Fatalf("accepted a rekey batch limit of %d bytes", size)
		}
	}
	limits["max_batch_bytes"] = 2 << 20
	// Lose the first reply and reopen with only the original request.
	if _, err := advance(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, table = open()
	request["max_rows"] = 2
	if _, err := advance(); err == nil {
		t.Fatal("accepted a changed page size on an incomplete retry")
	}
	request["max_rows"] = 1
	var progress receipt
	for step := range 3 {
		request["after_rows"] = progress.Copied
		progress, err = advance()
		if err != nil || progress.Copied != step+1 || progress.Complete || progress.ID != current.ID {
			t.Fatalf("step %d copied %d rows: %v", step, progress.Copied, err)
		}
		if step == 0 {
			inventory, err := table.FileInventoryJSON(secret)
			if err != nil || !bytes.Contains(inventory, []byte(`"pending"`)) {
				t.Fatalf("pending generation: %v", err)
			}
		}
		if step < 2 && progress.StagedID != "" {
			t.Fatal("incomplete successor was staged")
		}
	}
	if progress.Copied != 3 || len(progress.StagedID) != 32 || progress.StagedID == current.ID {
		t.Fatal("missing staged successor")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, table = open()
	if replay, err := advance(); err != nil || replay != progress {
		t.Fatalf("final copy retry changed the staged receipt: %v", err)
	}
	claim := map[string]any{"file_id": progress.StagedID, "rows_copied": progress.Copied}
	request["verified_successor"] = claim
	if _, err := advance(); err == nil {
		t.Fatal("accepted a copy cursor during verification")
	}
	delete(request, "after_rows")
	delete(request, "stage_only")
	claim["rows_copied"] = progress.Copied + 1
	if _, err := advance(); err == nil {
		t.Fatal("published successor with wrong row count")
	}
	claim["rows_copied"] = progress.Copied
	request["stage_only"] = true
	if checked, err := advance(); err != nil || checked != progress {
		t.Fatalf("staged verification changed the receipt: %v", err)
	}
	delete(request, "stage_only")
	for range 2 {
		published, err := advance()
		if err != nil || !published.Complete || published.Copied != 3 || published.ID != progress.StagedID {
			t.Fatalf("verified rotation did not publish exactly once: %v", err)
		}
	}
	if err := table.VerifyRetiredFile(secret, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := table.RetiredKeyDependenciesJSON(make([]byte, 32), ""); err == nil {
		t.Fatal("wrong operator admitted for retired dependencies")
	}
	if _, err := table.RetiredKeyDependenciesJSON(secret, strings.Repeat("a", 32)); err == nil {
		t.Fatal("unrecorded generation accepted")
	}
	retained, err := table.RetiredKeyDependenciesJSON(secret, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := table.VerifyRetiredFileWithTimeout(secret, "", 60_000); err != nil {
		t.Fatal(err)
	}
	if _, err := table.RetiredKeyDependenciesJSONWithTimeout(secret, strings.Repeat("a", 32), 60_000); err == nil {
		t.Fatal("bounded request accepted an unrecorded predecessor")
	}
	if bounded, err := table.RetiredKeyDependenciesJSONWithTimeout(secret, "", 60_000); err != nil || !bytes.Equal(bounded, retained) {
		t.Fatalf("bounded request changed dependency report: %v", err)
	}
	type descriptor struct {
		Reference string `json:"key_reference"`
	}
	var historical struct {
		ID   string `json:"file_id"`
		Keys struct {
			digests
			File  descriptor `json:"file"`
			Field descriptor `json:"field"`
		} `json:"key_dependencies"`
	}
	if err := json.Unmarshal(retained, &historical); err != nil {
		t.Fatal(err)
	}
	// The predecessor had already rewrapped the field key when the file rotated.
	if historical.ID != current.ID || historical.Keys.File.Reference != "key" || historical.Keys.Field.Reference != "next" {
		t.Fatal("retained descriptors do not match the generation at cutover")
	}
	if _, err := table.ReclaimRetiredFileJSON(secret, "", make([]byte, 32)); err == nil {
		t.Fatal("unverified reclaim accepted")
	}
	if _, err := table.ReclaimRetiredFileJSONWithTimeout(secret, "", make([]byte, 32), 60_000); err == nil {
		t.Fatal("bounded reclaim accepted an unverified digest")
	}
	if err := table.VerifyRetiredFile(secret, ""); err != nil {
		t.Fatal(err)
	}
	// Pin the exact predecessor recorded by the authenticated cutover.
	enrollment, err := table.PolicyJSON()
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		Retired struct {
			Files []struct {
				Keys struct {
					Digest []byte `json:"file_envelope_sha256"`
				}
			}
		} `json:"retired_generations"`
	}
	if json.Unmarshal(enrollment, &policy) != nil || len(policy.Retired.Files) != 1 {
		t.Fatal("missing predecessor")
	}
	digest := policy.Retired.Files[0].Keys.Digest
	if len(digest) != 32 {
		t.Fatal("missing envelope digest")
	}
	if historical.Keys.FileHash != hex.EncodeToString(digest) || historical.Keys.FileHash != current.Keys.FileHash ||
		len(historical.Keys.FieldHash) != 64 || historical.Keys.FieldHash == current.Keys.FieldHash {
		t.Fatal("retained envelope digests do not match field rewrap and signed file cutover")
	}
	for _, expected := range []string{"true", "false"} {
		removed, err := table.ReclaimRetiredFileJSONWithTimeout(secret, "", digest, 60_000)
		if err != nil || string(removed) != expected {
			t.Fatalf("retired generation removal: %v, removed=%s", err, removed)
		}
	}
	if removed, err := table.ReclaimRetiredFileJSON(secret, "", digest); err != nil || string(removed) != "false" {
		t.Fatalf("retired generation retry without timeout: %v, removed=%s", err, removed)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	_, table = open()
	if _, err := table.RetiredKeyDependenciesJSON(secret, ""); err == nil {
		t.Fatal("reported dependencies for a reclaimed file")
	}
	grant := protectedProof(t, table, secret, "read", false, "reader", "doctor")
	row, _, err := table.Get(grant, "c", true)
	if err != nil || !bytes.Contains(row, []byte("protected")) {
		t.Fatalf("read successor: %v", err)
	}
}
