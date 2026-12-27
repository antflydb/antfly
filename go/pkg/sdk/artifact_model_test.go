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
	stdjson "encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestReplaceArtifactModel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch || r.URL.Path != "/db/v1/tables/records/artifacts/advice/enrichment" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		var body map[string]any
		if err := stdjson.NewDecoder(r.Body).Decode(&body); err != nil || body["role"] != "reviewer" || body["model"] != "next" {
			t.Errorf("bad replacement payload %v, %v", body, err)
		}
		w.Header().Set("Content-Type", "application/json")
		if reprocess, ok := body["reprocess"].(map[string]any); ok {
			w.WriteHeader(202)
			if reprocess["selection"] == "all" {
				_, _ = w.Write([]byte("{}"))
				return
			}
			_, _ = w.Write([]byte(`{"job_id":23,"selection":"previous_model","phase":"queued"}`))
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer server.Close()
	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	body := ArtifactModelReplacement{Provider: "openai", Role: "reviewer", Model: "next"}
	job, err := client.ReplaceArtifactModel(context.Background(), "records", "advice", body)
	if err != nil || job != nil {
		t.Fatalf("unexpected job %v, %v", job, err)
	}
	body.Reprocess.Selection = "previous_model"
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if !info.Reused {
				t.Error("replacement left the no-job response unread")
			}
		},
	})
	job, err = client.ReplaceArtifactModel(ctx, "records", "advice", body)
	if err != nil || job == nil || job.JobId != 23 || job.Selection != "previous_model" {
		t.Fatalf("expected a queued replacement job, got %v, %v", job, err)
	}
	body.Reprocess.Selection = "all"
	if job, err := client.ReplaceArtifactModel(ctx, "records", "advice", body); err == nil || job != nil {
		t.Fatalf("accepted a queued replacement without a job ID: %v, %v", job, err)
	}
}
