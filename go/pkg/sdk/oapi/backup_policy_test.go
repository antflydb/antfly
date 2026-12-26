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

package oapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/admission"
)

func TestBackupRedirectPolicy(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{307, 308} {
		for _, bounded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/bounded=%t", status, bounded), func(t *testing.T) {
				var submitted, followed, callbacks atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/target" {
						followed.Add(1)
						return
					}
					if r.URL.Path == "/db/v1/status" {
						if r.Header.Get("Cookie") != "session=caller" {
							t.Error("unrelated operation lost caller cookie")
						}
					} else {
						if r.Header.Get("Cookie") != "" {
							t.Error("sent caller cookie to recovery endpoint")
						}
						http.SetCookie(w, &http.Cookie{Name: "session", Value: "unexpected", Path: "/"})
					}
					submitted.Add(1)
					http.Redirect(w, r, "/target", status)
				}))
				defer server.Close()
				original := server.Client()
				jar, err := cookiejar.New(nil)
				if err != nil {
					t.Fatal(err)
				}
				origin, err := url.Parse(server.URL)
				if err != nil {
					t.Fatal(err)
				}
				jar.SetCookies(origin, []*http.Cookie{{Name: "session", Value: "caller", Path: "/"}})
				original.Jar = jar
				original.CheckRedirect = func(*http.Request, []*http.Request) error { callbacks.Add(1); return nil }
				var transport HttpRequestDoer = original
				if bounded {
					owner, err := admission.New(original, &admission.Config{MaxConcurrentRequests: 1})
					if err != nil {
						t.Fatal(err)
					}
					defer owner.Close()
					transport = owner
				}
				client, err := NewClient(server.URL, WithHTTPClient(transport))
				if err != nil {
					t.Fatal(err)
				}
				check := func(resp *http.Response, err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
					resp.Body.Close()
					if resp.StatusCode != status {
						t.Fatalf("expected original HTTP %d, got %d for %s", status, resp.StatusCode, resp.Request.URL)
					}
				}
				check(client.Backup(ctx, BackupJSONRequestBody{}))
				check(client.BackupTable(ctx, "docs", BackupTableJSONRequestBody{}))
				check(client.BackupNamespaceTable(ctx, "db", "ns", "docs", BackupNamespaceTableJSONRequestBody{}))
				check(client.ListBackups(ctx, nil))
				key := "operation"
				check(client.Restore(ctx, &RestoreParams{IdempotencyKey: &key}, RestoreJSONRequestBody{}))
				check(client.RestoreTable(ctx, "docs", nil, RestoreTableJSONRequestBody{}))
				check(client.RestoreNamespaceTable(ctx, "db", "ns", "docs", nil, RestoreNamespaceTableJSONRequestBody{}))
				check(client.GetRestoreJob(ctx, "123"))
				check(client.ListRestoreJobs(ctx, nil))
				check(client.CancelRestoreJob(ctx, "123"))
				const jsonType = "application/json"
				check(client.BackupWithBody(ctx, jsonType, strings.NewReader("{}")))
				check(client.BackupTableWithBody(ctx, "docs", jsonType, strings.NewReader("{}")))
				check(client.BackupNamespaceTableWithBody(ctx, "db", "ns", "docs", jsonType, strings.NewReader("{}")))
				check(client.RestoreWithBody(ctx, nil, jsonType, strings.NewReader("{}")))
				check(client.RestoreTableWithBody(ctx, "docs", nil, jsonType, strings.NewReader("{}")))
				check(client.RestoreNamespaceTableWithBody(ctx, "db", "ns", "docs", nil, jsonType, strings.NewReader("{}")))
				if submitted.Load() != 16 || followed.Load() != 0 || callbacks.Load() != 0 {
					t.Fatalf("submitted=%d followed=%d callbacks=%d", submitted.Load(), followed.Load(), callbacks.Load())
				}
				if cookies := jar.Cookies(origin); original.Jar != jar || len(cookies) != 1 || cookies[0].Value != "caller" {
					t.Fatal("modified caller cookie jar")
				}
				resp, err := client.GetStatus(ctx)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK || followed.Load() != 1 || callbacks.Load() != 1 {
					t.Fatal("changed redirect policy for unrelated operations")
				}
			})
		}
	}
}

type ordinaryBackupTransport struct{}

func (ordinaryBackupTransport) Do(*http.Request) (*http.Response, error) {
	panic("ordinary transport must not receive a restore")
}

type explicitBackupTransport struct{ ordinaryBackupTransport }

func (explicitBackupTransport) DoBackupNoReplay(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody}, nil
}

func TestBackupCustomTransportRequiresExplicitContract(t *testing.T) {
	for _, transport := range []HttpRequestDoer{ordinaryBackupTransport{}, explicitBackupTransport{}} {
		bounded, err := admission.New(transport, &admission.Config{MaxConcurrentRequests: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer bounded.Close()
		for _, next := range []HttpRequestDoer{transport, bounded} {
			client, err := NewClient("https://example.invalid", WithHTTPClient(next))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Restore(context.Background(), nil, RestoreJSONRequestBody{})
			if _, ok := transport.(BackupNoReplayDoer); ok {
				if err != nil || resp.StatusCode != http.StatusAccepted {
					t.Fatalf("explicit backup transport response=%v err=%v", resp, err)
				}
				resp.Body.Close()
			} else if err == nil || !strings.Contains(err.Error(), "BackupNoReplayDoer") {
				t.Fatalf("expected unsupported transport refusal, got %v", err)
			}
			if bounded.Stats().Active != 0 {
				t.Fatal("restore leaked admission")
			}
		}
	}
}
