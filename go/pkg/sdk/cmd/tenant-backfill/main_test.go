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

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk"
)

func TestBackfill(t *testing.T) {
	const owners = `{"one":{"tenant_id":"a","local_id":"k"},"two":{"tenant_id":"b","local_id":"k"}}`
	const rows = `{"key":"one","document":{"amount":9007199254740993}}
{"key":"two","document":{"tenant_id":"b"}}`
	path := filepath.Join(t.TempDir(), "batches")
	var report bytes.Buffer
	if err := build([]byte(owners), strings.NewReader(rows), path, "", false, &report); err != nil {
		t.Fatal(err)
	}
	var metrics map[string]usage
	if err := json.Unmarshal(report.Bytes(), &metrics); err != nil || len(metrics) != 2 || metrics["a"].Rows != 1 || metrics["b"].DocumentBytes == 0 {
		t.Fatal(report.String())
	}
	output, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(output, []byte(`"amount":9007199254740993`)) || !bytes.Contains(output, []byte(`"tenant_id":"a"`)) || bytes.Count(output, []byte("\n")) != 2 {
		t.Fatalf("%v %s", err, output)
	}
	if err := build([]byte(owners), strings.NewReader(rows), path, "a", true, io.Discard); err == nil {
		t.Fatal("overwrote existing plan")
	}
	if err := build([]byte(owners), strings.NewReader(rows), path+".delete", "a", true, io.Discard); err != nil {
		t.Fatal(err)
	}
	deletion, err := os.ReadFile(path + ".delete")
	if err != nil || string(deletion) != "{\"deletes\":[\"t/YQ/aw\"],\"sync_level\":\"write\"}\n" {
		t.Fatalf("%v %s", err, deletion)
	}
	for _, bad := range []struct{ manifest, input string }{
		{owners, strings.Replace(rows, `"b"`, `"a"`, 1)},
		{owners, strings.Replace(rows, `"b"`, `null`, 1)},
		{owners, strings.Replace(rows, `"tenant_id":"b"`, `"tenant_id":"a","tenant_id":"b"`, 1)},
		{owners, strings.Replace(rows, `"tenant_id":"b"`, `"audience_id":"red"`, 1)},
		{owners, strings.Split(rows, "\n")[0]},
		{owners, rows + "\n" + rows},
		{strings.Replace(owners, `"local_id":"k"`, `"local_id":"`+strings.Repeat("k", 765)+`"`, 1), rows},
		{strings.Replace(owners, `"b"`, `"a"`, 1), rows[:strings.LastIndex(rows, "{")+1] + "}}"},
		{strings.Replace(owners, `"two"`, `"one"`, 1), rows},
	} {
		if err := build([]byte(bad.manifest), strings.NewReader(bad.input), path+".bad", "a", false, io.Discard); err == nil {
			t.Errorf("accepted %s", bad.input)
		}
		if _, err := os.Stat(path + ".bad"); !os.IsNotExist(err) {
			t.Fatal("published invalid partial output")
		}
	}
}

func TestEvidenceRekeyUsesSDKLayout(t *testing.T) {
	doc := map[string]json.RawMessage{}
	key, err := rekey(doc, assignment{Tenant: "a", Local: "x", Audience: "red"})
	p, _ := sdk.NewTenantPartition("a")
	want, _, _ := p.EvidenceDocument("red", sdk.TenantEvidence{ID: "x", EntityID: "john", Embedding: []float32{1}})
	if err != nil || key != want || string(doc["audience_id"]) != `"red"` || string(doc["evidence_id"]) != `"x"` {
		t.Fatalf("%s %v", key, err)
	}
}
