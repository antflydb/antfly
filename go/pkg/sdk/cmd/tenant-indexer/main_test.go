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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk"
)

func TestPublishAndReadBack(t *testing.T) {
	const source = `{"scope":{"tenant_id":"alpha","audience_id":"red","collection":"handbook","table_id":20,"generation":1,"dimensions":2},"events":[{"tenant_id":"alpha","audience_id":"red","collection":"handbook","revision":1,"evidence":{"id":"a","entity_id":"e","label":"John Smith","embedding":[1,0]}}]}`
	for _, corrupt := range []bool{false, true} {
		docs := map[string]any{}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if !strings.Contains(r.URL.Path, "/tenant_grants/") {
				t.Error("unexpected target", r.URL.Path)
				http.Error(w, "", 400)
				return
			}
			switch r.Method {
			case "POST":
				var batch sdk.BatchRequest
				if json.NewDecoder(r.Body).Decode(&batch) != nil || len(batch.Inserts) != 1 || batch.SyncLevel != sdk.SyncLevelWrite {
					t.Error("bad batch")
				}
				for key, value := range batch.Inserts {
					if !strings.HasPrefix(key, "p1/") {
						t.Error("worker modified a grant")
					}
					docs[key] = value
				}
				w.WriteHeader(http.StatusCreated)
			case "GET":
				for key, doc := range docs {
					if strings.HasSuffix(r.URL.Path, key) && !corrupt {
						_ = json.NewEncoder(w).Encode(doc)
						return
					}
				}
				_, _ = w.Write([]byte("{}"))
			default:
				t.Error(r.Method)
			}
		}))
		client, err := sdk.NewAntflyClient(server.URL, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		other := &sdk.TenantIndexPromotion{TenantID: "beta", AudienceID: "red", Collection: "handbook", TableID: 20, Revision: 1, FirstGeneration: 1, Principal: "basic:reader"}
		if err := run(t.Context(), strings.NewReader(source), &out, client, other); err == nil || len(docs) != 0 || out.Len() != 0 {
			t.Fatal("staged or acknowledged a job outside the issuer policy")
		}
		err = run(context.Background(), strings.NewReader(source+"\n"+source), &out, client, nil)
		server.Close()
		if corrupt {
			if err == nil || out.Len() != 0 {
				t.Fatal("acknowledged inconsistent data")
			}
		} else {
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			if err != nil || len(docs) != 2 || len(lines) != 2 || lines[0] != lines[1] {
				t.Fatalf("stage and replay %v %s", err, lines)
			}
		}
	}
}

func TestRejectMalformedSnapshotBeforeStaging(t *testing.T) {
	for _, input := range []string{
		`{"scope":{},"extra_field":true}`,
		`{"scope":{},"scope":{}}`,
		`{"events":[{"tenant_id":"a","tenant_id":"b"}]}`,
		`{}`,
	} {
		var out bytes.Buffer
		if err := run(context.Background(), strings.NewReader(input), &out, nil, nil); err == nil || out.Len() != 0 {
			t.Fatalf("accepted malformed snapshot %s", input)
		}
	}
}

func TestIssuerAccessFileRequiresExplicitOperation(t *testing.T) {
	for _, in := range []string{
		`{"tenant_id":"a","principal":"basic:r","allow":{"a":1,"a":2}}`,
		`{"allow":{},"principal":"one","principal":"two"}`,
		`{"allow":{},"access_digest":"injected"}`,
		`{"allow":{},"ids":["a"]}`,
		`{"ids":["a"],"extra":1}`,
		`{}`,
	} {
		for _, withdraw := range []bool{true, false} {
			if _, err := applyAccess(t.Context(), nil, []byte(in), withdraw); err == nil {
				t.Fatalf("unexpected issuer access %s", in)
			}
		}
	}
}
