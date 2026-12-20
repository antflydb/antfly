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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk"
)

func TestLiveAuthority(t *testing.T) {
	for _, reply := range []string{
		`{"revision":1,"allow":["a"]}`, `{"revision":2,"allow":[]}`, `{"revision":0,"allow":["a"]}`,
		`{"revision":2,"allow":["a","a"]}`, `{"revision":2,"allow":["foreign"]}`,
		`{"revision":2,"allow":["a"],"allow":[]}`, `{"revision":2}`, "redirect", "outage",
	} {
		t.Run(reply, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var in request
				if r.Method != "POST" || r.URL.Path != "/decision" || r.Header.Get("Authorization") != "Bearer operator" || json.NewDecoder(r.Body).Decode(&in) != nil || in.Scope.Principal != "reader" || len(in.Items) != 2 {
					t.Error("unexpected upstream request")
					w.WriteHeader(400)
					return
				}
				if reply == "redirect" {
					http.Redirect(w, r, "/other", 307)
					return
				}
				if reply == "outage" {
					w.WriteHeader(503)
					return
				}
				_, _ = w.Write([]byte(reply))
			}))
			defer server.Close()
			check, err := upstream(server.Client(), server.URL+"/decision", "operator")
			if err != nil {
				t.Fatal(err)
			}
			rev, allowed, err := check(t.Context(), sdk.TenantACLScope{Principal: "reader"}, []sdk.TenantACLItem{{EvidenceID: "a"}, {EvidenceID: "b"}})
			switch reply {
			case `{"revision":1,"allow":["a"]}`:
				if err != nil || rev != 1 || !allowed["a"] || allowed["b"] {
					t.Fatal(rev, allowed, err)
				}
			case `{"revision":2,"allow":[]}`:
				if err != nil || rev != 2 || allowed["a"] || allowed["b"] {
					t.Fatal(rev, allowed, err)
				}
			default:
				if err == nil || rev != 0 || allowed != nil {
					t.Fatal("invalid authority accepted", reply)
				}
			}
		})
	}
	for _, url := range []string{"http://localhost/decision", "https://user@domain/path", "https://host?token=example"} {
		if _, err := upstream(http.DefaultClient, url, "token"); err == nil {
			t.Fatal("unsafe endpoint", url)
		}
	}
}
