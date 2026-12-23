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

package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"
)

func TestTenantWork(t *testing.T) {
	replies := []struct{ command, table, column, payload string }{
		{"SUBMIT TENANT JOB", "docs", "job", `{"id":"one","status":"pending","rows_affected":0}`},
		{"TENANT JOB STATUS", "docs", "job", `{"id":"one","status":"completed","rows_affected":2}`},
		{"CANCEL TENANT JOB", "docs", "job", `{"id":"other","status":"canceled","rows_affected":0}`},
		{"SUBMIT TENANT JOB", "docs", "job", `{"id":"join","task":"sql","status":"pending","rows_affected":0}`},
		{"SUBMIT TENANT JOB", "docs", "job", `{"id":"index","task":"index","status":"pending","rows_affected":0}`},
		{"SUBMIT TENANT JOB", "replica", "job", `{"id":"follow","task":"replicate","status":"pending","rows_affected":0}`},
		{"CANCEL TENANT JOB", "replica", "job", `{"id":"follow","task":"replicate","status":"canceled","rows_affected":8192}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"caught_up","sequence":1,"head":1,"rows_affected":1}`},
		{"CUTOVER TENANT REPLICA", "replica", "replica", `{"status":"replaying","sequence":1,"head":2,"rows_affected":1}`},
		{"CUTOVER TENANT REPLICA", "replica", "replica", `{"status":"caught_up","sequence":2,"head":2,"rows_affected":1}`},
		{"CUTOVER TENANT REPLICA", "replica", "replica", `{"status":"cutover","sequence":2,"head":2,"rows_affected":0}`},
		{"CUTOVER TENANT REPLICA", "replica", "replica", `{"status":"caught_up","sequence":2,"head":2,"rows_affected":0}`},
		{"CUTOVER TENANT REPLICA", "replica", "replica", `{"status":"caught_up","sequence":2,"head":2,"rows_affected":0}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"cutover","sequence":2,"head":2,"rows_affected":0}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"caught_up","sequence":1,"head":2,"rows_affected":0}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"retiring","sequence":3,"head":3,"rows_affected":4}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"retired","sequence":4,"head":4,"rows_affected":0}`},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req SQLRequest
		var table string
		if len(replies) == 0 || json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Parameters) != 2 || json.Unmarshal(req.Parameters[1], &table) != nil {
			t.Error("unexpected request")
			w.WriteHeader(400)
			return
		}
		want := replies[0]
		replies = replies[1:]
		if req.Statement != want.command+" $1 ON $2" || table != want.table {
			t.Error(req)
		}
		if want.column == "replica" && string(req.Parameters[0]) != `{"source":"docs"}` {
			t.Error("wrong source")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": want.column, "type": "string"}}, "rows": [][]string{{want.payload}}})
	}))
	defer server.Close()
	c, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := t.Context()
	if _, err := c.TenantSQLJobStatus(ctx, "docs", "../other"); err == nil {
		t.Fatal("invalid job id accepted")
	}
	if j, err := c.SubmitTenantSQLJob(ctx, "docs", "one", "DELETE FROM docs WHERE label=$1", json.RawMessage(`"test"`)); err != nil || j.Status != "pending" {
		t.Fatal(j, err)
	}
	if j, err := c.TenantSQLJobStatus(ctx, "docs", "one"); err != nil || j.RowsAffected != 2 {
		t.Fatal(j, err)
	}
	if _, err := c.CancelTenantSQLJob(ctx, "docs", "one"); err == nil {
		t.Fatal("wrong job accepted")
	}
	for _, req := range []TenantJobRequest{
		{ID: "bad", Task: "sync", Source: "docs"}, {ID: "bad", Task: "index"}, {ID: "bad", Task: "index", Keys: []string{"same", "same"}}, {ID: "bad", Task: "replicate", Statement: "DELETE FROM docs", Source: "s"},
		{ID: "bad", Statement: "DELETE FROM docs", ReadTables: []string{"a", "a"}},
	} {
		if _, err := c.SubmitTenantJob(ctx, "docs", req); err == nil {
			t.Fatalf("accepted %#v", req)
		}
	}
	for _, req := range []TenantJobRequest{
		{ID: "join", Task: "sql", Statement: "UPDATE docs SET label=s.label FROM s WHERE docs._id=s._id", ReadTables: []string{"s"}},
		{ID: "index", Task: "index", Keys: []string{"t/YQ/Yg"}},
		{ID: "follow", Task: "replicate", Source: "docs"},
	} {
		table := "docs"
		if req.Source != "" {
			table = "replica"
		}
		if j, err := c.SubmitTenantJob(ctx, table, req); err != nil || j.Task != req.Task {
			t.Fatal(j, err)
		}
	}
	if j, err := c.CancelTenantSQLJob(ctx, "replica", "follow"); err != nil || j.RowsAffected != 8192 {
		t.Fatal(j, err)
	}
	if p, err := c.SyncTenantReplica(ctx, "docs", "replica"); err != nil || p.Status != "caught_up" {
		t.Fatal(p, err)
	}
	if p, err := c.CutoverTenantReplica(ctx, "docs", "replica"); err != nil || p.Status != "cutover" {
		t.Fatal(p, err)
	}
	if _, err := c.CutoverTenantReplica(ctx, "docs", "replica"); err == nil {
		t.Fatal("accepted repeated catch-up without a handoff")
	}
	if err := c.RunTenantReplica(ctx, "docs", "replica", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SyncTenantReplica(ctx, "docs", "replica"); err == nil {
		t.Fatal("accepted inconsistent source position")
	}
	if err := c.RunTenantReplica(ctx, "docs", "replica", time.Second); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if len(replies) != 0 {
		t.Fatal("unfinished sequence")
	}
}

func TestTenantDelivery(t *testing.T) {
	responses := []struct{ column, result string }{
		{"export", `{"scope":"grant1","head":4,"rows":{"b":{"x":2},"a":{"x":1}},"next":"b"}`},
		{"export", `{"scope":"grant1","head":4,"rows":{},"next":""}`},
		{"tenant_log", `{"scope":"grant1","head":6,"available_from":1,"cursor":5,"entry":{"sequence":5,"first":5,"last":6,"inserts":{"a":{"x":4}}}}`},
		{"tenant_log", `{"scope":"grant1","head":6,"available_from":1,"cursor":6,"entry":{"sequence":6,"first":5,"last":6,"inserts":{},"deletes":["b"]}}`},
		{"tenant_log", `{"scope":"grant2","head":6,"available_from":1,"cursor":6}`},
		{"export", `{"scope":"grant1","head":5,"rows":{},"next":""}`},
		{"tenant_log", `{"scope":"grant1","head":6,"available_from":1,"cursor":6,"entry":{"sequence":6,"first":5,"last":6,"inserts":{}}}`},
		{"tenant_log", `{"scope":"grant1","head":6,"available_from":1,"cursor":5,"entry":{"sequence":5,"first":5,"last":6,"inserts":{"a":{"x":4}}}}`},
		{"tenant_log", `{"scope":"grant2","head":6,"available_from":1,"cursor":6,"entry":{"sequence":6,"first":5,"last":6,"inserts":{},"deletes":["b"]}}`},
		{"job", `{"id":"transform","task":"wasm","status":"pending","rows_affected":0}`},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req SQLRequest
		if len(responses) == 0 || json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Parameters) != 2 || string(req.Parameters[1]) != `"docs"` {
			t.Error("unexpected delivery request")
			w.WriteHeader(400)
			return
		}
		next := responses[0]
		responses = responses[1:]
		if req.Statement != map[string]string{"export": "EXPORT TENANT DOCUMENTS", "tenant_log": "READ TENANT LOG", "job": "SUBMIT TENANT JOB"}[next.column]+" $1 ON $2" {
			t.Error(req.Statement)
		}
		if next.column == "job" {
			var data TenantJobRequest
			if json.Unmarshal(req.Parameters[0], &data) != nil || string(data.Module) != "\x00asm\x01\x00\x00\x00" {
				t.Error("module changed")
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": next.column, "type": "string"}}, "rows": [][]string{{next.result}}})
	}))
	defer server.Close()
	c, err := NewAntflyClient(server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := t.Context()
	var seen []string
	pos, err := c.ExportTenantDocuments(ctx, "docs", 2, func(key string, doc json.RawMessage) error { seen = append(seen, key); return nil })
	if err != nil || !slices.Equal(seen, []string{"a", "b"}) || pos.After != 4 || pos.Scope != "grant1" {
		t.Fatal(err, seen, pos)
	}
	follow, cancel := context.WithCancel(ctx)
	defer cancel()
	calls := 0
	err = c.FollowTenantLog(follow, "docs", pos, time.Millisecond, func(cursor TenantLogCursor, entries []TenantLogEntry) error {
		calls++
		if cursor.After != 6 || len(entries) != 2 || string(entries[0].Inserts["a"]) != `{"x":4}` || !slices.Equal(entries[1].Deletes, []string{"b"}) {
			t.Fatal(cursor, entries)
		}
		cancel()
		return nil
	})
	if calls != 1 || !errors.Is(err, context.Canceled) {
		t.Fatal(err, calls)
	}
	if _, err = c.ReadTenantLog(ctx, "docs", &pos); !errors.Is(err, errTenantDelivery) {
		t.Fatal("accepted changed grant", err)
	}
	if _, err = c.ExportTenantPage(ctx, "docs", &TenantExportCursor{Scope: "grant1", Head: 4, After: "b"}, 2); !errors.Is(err, errTenantDelivery) {
		t.Fatal("accepted changed head", err)
	}
	if _, err = c.ReadTenantLog(ctx, "docs", &pos); !errors.Is(err, errTenantDelivery) {
		t.Fatal("skipped a fragment", err)
	}
	// Changing the grant between fragments must discard the entire commit.
	err = c.FollowTenantLog(ctx, "docs", pos, time.Millisecond, func(TenantLogCursor, []TenantLogEntry) error {
		t.Fatal("applied a partial or mixed-grant transaction")
		return nil
	})
	if !errors.Is(err, errTenantDelivery) {
		t.Fatal("accepted a replacement grant mid-commit", err)
	}
	job := TenantJobRequest{ID: "transform", Task: "wasm", Keys: []string{"a"}}
	if _, err = c.SubmitTenantJob(ctx, "docs", job); err == nil {
		t.Fatal("accepted missing module")
	}
	job.Module = []byte("\x00asm\x01\x00\x00\x00")
	if _, err = c.SubmitTenantJob(ctx, "docs", job); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if len(responses) != 0 {
		t.Fatal("incomplete sequence")
	}
}

// TestTenantNativeGroupHandoff starts one event behind. Race the quiet
// confirmation with another committed write on the initiating member.
func TestTenantNativeGroupHandoff(t *testing.T) {
	args := flag.Args()
	if len(args) != 2 || args[0] != "tenant-group-handoff" {
		t.Skip("requires the grouped tenant placement fixture")
	}
	var password string
	if err := json.NewDecoder(os.Stdin).Decode(&password); err != nil {
		t.Fatal(err)
	}
	c := tenantFixtureClient(t, args[1], "tenant-worker", password)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer := tenantFixtureClient(t, args[1], "tenant-worker", password)
	calls := 0
	c.client.RequestEditors = append(c.client.RequestEditors, func(ctx context.Context, _ *http.Request) error {
		calls++
		if calls != 2 {
			return nil
		}
		result, err := writer.ExecuteSQL(ctx, SQLRequest{
			Statement:  "UPDATE tenant_docs SET label='concurrent' WHERE _id=$1",
			Parameters: []json.RawMessage{json.RawMessage(`"t/dDA/YQ"`)},
		})
		if err != nil {
			return err
		}
		if result.RowsAffected != 1 {
			return errors.New("missing concurrent group write")
		}
		return nil
	})
	progress, err := c.CutoverTenantReplica(ctx, "tenant_docs", "tenant_copy")
	if err != nil || progress.Status != "cutover" || progress.RowsAffected != 0 || calls != 3 {
		t.Fatal(progress, err, calls)
	}
	rows, err := writer.ExecuteSQL(ctx, SQLRequest{Statement: "SELECT label FROM tenant_copy"})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || string(rows.Rows[0][0]) != `"concurrent"` {
		t.Fatal("lost concurrent group write", rows, err)
	}
}

// TestTenantNativeDelivery consumes two multi-fragment commits from the
// six-process test, using the position recorded by a different client.
func TestTenantNativeDelivery(t *testing.T) {
	args := flag.Args()
	if len(args) != 2 || args[0] != "tenant-delivery" {
		t.Skip("requires tenant snapshot and log fixture")
	}
	var input struct {
		Password string
		Cursor   TenantLogCursor
	}
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		t.Fatal(err)
	}
	c := tenantFixtureClient(t, args[1], "tenant-worker", input.Password)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const table = "tenant_docs"
	rows := 0
	head, err := c.ExportTenantDocuments(ctx, table, 1, func(key string, raw json.RawMessage) error {
		var record struct{ Account, Label string }
		if json.Unmarshal(raw, &record) != nil || record.Account != "t0" || record.Label != "t0" {
			return errors.New("unexpected snapshot row")
		}
		rows++
		return nil
	})
	if err != nil || rows != 1 || head.Scope != input.Cursor.Scope || head.After != input.Cursor.After+4 {
		t.Fatal("snapshot disagrees with write sequence", err, rows)
	}
	page, err := c.ReadTenantLog(ctx, table, &head)
	if err != nil || page.Entry != nil {
		t.Fatal("snapshot did not reach head", err)
	}
	keys := map[string]bool{}
	commits := 0
	err = c.FollowTenantLog(ctx, table, input.Cursor, time.Millisecond, func(cursor TenantLogCursor, fragments []TenantLogEntry) error {
		commits++
		if len(fragments) != 2 || cursor.After != input.Cursor.After+2*uint64(commits) {
			return errors.New("unexpected commit boundary")
		}
		for _, part := range fragments {
			for key := range part.Inserts {
				if commits != 1 || keys[key] {
					return errors.New("unexpected insert")
				}
				keys[key] = true
			}
			for _, key := range part.Deletes {
				if commits != 2 || !keys[key] {
					return errors.New("unexpected delete")
				}
				delete(keys, key)
			}
		}
		if commits == 1 && len(keys) != 129 {
			return errors.New("incomplete first commit")
		}
		if cursor == head {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || commits != 2 || len(keys) != 0 {
		t.Fatal("replication incomplete", err, commits, len(keys))
	}
}
