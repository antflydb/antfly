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
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

func fixtureJob() TenantIndexJob {
	job := TenantIndexJob{Scope: TenantIndexScope{"alpha", "red", "handbook", 7, 19, 2}, Redirects: map[string]string{"alias": "john"}, Suppressed: []string{"secret"}}
	add := func(id, entity, label string, v []float32, rev uint64, deleted bool, edges ...string) {
		job.Events = append(job.Events, TenantContribution{"alpha", "red", "handbook", rev, deleted, TenantEvidence{id, entity, label, v, edges}})
	}
	add("r", "root", "Root", []float32{1, 0}, 1, false, "alias", "secret", "dead")
	add("a", "alias", "Red handbook", []float32{1, 0}, 1, false, "root")
	add("b", "john", "Other source", []float32{-1, 0}, 1, false)
	add("old", "dead", "Revoked", []float32{1, 0}, 1, false)
	add("old", "dead", "", nil, 2, true)
	add("hidden", "secret", "Hidden", []float32{1, 0}, 1, false)
	return job
}

func TestTenantIndexUsesIndependentIdentityLimits(t *testing.T) {
	job := fixtureJob()
	job.Events = job.Events[:1]
	job.Scope.TenantID = strings.Repeat("t", 256)
	job.Scope.AudienceID = strings.Repeat("a", 256)
	event := &job.Events[0]
	event.TenantID, event.AudienceID = job.Scope.TenantID, job.Scope.AudienceID
	event.Evidence.ID = strings.Repeat("e", 256)

	// Physical document keys combine the IDs. Index pages use digest keys.
	partition, err := NewTenantPartition(event.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := partition.EvidenceDocument(event.AudienceID, event.Evidence); err == nil {
		t.Fatal("oversized physical document key accepted")
	}
	if _, err := job.stage(t.Context(), func(context.Context, string, string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	event.Evidence.ID += "x"
	if _, err := job.resolve(t.Context()); err == nil {
		t.Fatal("oversized evidence ID accepted")
	}
}

func TestTenantIndexReplay(t *testing.T) {
	job := fixtureJob()
	ctx := context.Background()
	pages := map[string]map[string]string{}
	sink := func(_ context.Context, key, body string) error {
		pages[key] = map[string]string{"index_page": body}
		return nil
	}
	pub, err := job.stage(ctx, sink)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != 2 || pages["p1/"+pub.Digest] == nil {
		t.Fatal("missing manifest")
	}
	for _, page := range pages {
		if strings.Contains(page["index_page"], "secret") || strings.Contains(page["index_page"], "Revoked") {
			t.Fatal("hidden record survived")
		}
	}
	data, err := json.Marshal(struct {
		Digest  string                       `json:"digest"`
		Inserts map[string]map[string]string `json:"inserts"`
	}{pub.Digest, pages})
	if err != nil {
		t.Fatal(err)
	}
	const path = "../../../zig/pkg/antfly/src/api/sql/testing/lifecycle/tenant_index_fixture.json"
	if os.Getenv("ANTFLY_UPDATE_TENANT_FIXTURE") == "1" {
		if err := os.WriteFile(path, append(data, '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(golden)) != string(data) {
		t.Fatalf("native fixture drift: %v", err)
	}
	job.Events[0], job.Events[4] = job.Events[4], job.Events[0]
	job.Events = append(job.Events, job.Events[0])
	again, err := job.stage(ctx, sink)
	if err != nil || !reflect.DeepEqual(pub, again) {
		t.Fatal("replay changed digest", err)
	}
	for _, mutation := range []func(*TenantIndexJob){
		func(j *TenantIndexJob) { j.Events[3].TenantID = "other" },
		func(j *TenantIndexJob) { j.Events[4].AudienceID = "blue" },
		func(j *TenantIndexJob) { j.Events[4].Revision = 1 },
		func(j *TenantIndexJob) { j.Redirects["john"] = "alias" },
		func(j *TenantIndexJob) { j.Events[2].Collection = "elsewhere" },
	} {
		bad := fixtureJob()
		mutation(&bad)
		if _, err := bad.stage(ctx, func(context.Context, string, string) error { t.Fatal("published invalid job"); return nil }); err == nil {
			t.Fatal("accepted invalid source")
		}
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := job.stage(stop, sink); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	n := 0
	if ref, err := job.stage(ctx, func(context.Context, string, string) error { n++; return errors.New("node down") }); ref != nil || err == nil || n != 1 {
		t.Fatal("promoted an incomplete publication")
	}
}

func TestTenantIndexBeyondSQLRowLimit(t *testing.T) {
	j := fixtureJob()
	src := j.Events[1]
	j.Events = nil
	for i := range 10000 {
		src.Evidence.ID = fmt.Sprintf("e%05d", i)
		src.Evidence.EntityID = src.Evidence.ID
		j.Events = append(j.Events, src)
	}
	count, size := 0, 0
	pub, err := j.stage(context.Background(), func(ctx context.Context, key, body string) error { count++; size += len(body); return nil })
	if err != nil || pub == nil || count != 85 {
		t.Fatal(err, count)
	}
	t.Logf("10,000 records, %d objects, %d payload bytes", count, size)
}
