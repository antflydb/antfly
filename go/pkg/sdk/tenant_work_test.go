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
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
		{"CUTOVER TENANT REPLICA", "replica", "replica", `{"status":"cutover","sequence":2,"head":2,"rows_affected":1}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"cutover","sequence":2,"head":2,"rows_affected":0}`},
		{"SYNC TENANT REPLICA", "replica", "replica", `{"status":"caught_up","sequence":1,"head":2,"rows_affected":0}`},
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
	if err := c.RunTenantReplica(ctx, "docs", "replica", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SyncTenantReplica(ctx, "docs", "replica"); err == nil {
		t.Fatal("accepted inconsistent source position")
	}
	server.Close()
	if len(replies) != 0 {
		t.Fatal("unfinished sequence")
	}
}
