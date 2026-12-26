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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTenantReaderFailover(t *testing.T) {
	var count [2]atomic.Int32
	var status atomic.Int32
	var truncated atomic.Bool
	var quota atomic.Bool
	handler := func(host int) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			count[host].Add(1)
			if r.Header.Get("Authorization") != "Bearer same-token" {
				t.Error("credential changed")
			}
			var req SQLRequest
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Statement != "SEARCH TENANT INDEX $1 ON $2" {
				t.Error("unexpected query")
			}
			w.Header().Set("Content-Type", "application/json")
			if host == 0 && status.Load() != 200 {
				code := "42501"
				if status.Load() == 429 {
					code = "53300"
				}
				if status.Load() == 503 {
					code = "08006"
					if quota.Load() {
						code = "53300"
					}
				}
				if truncated.Load() {
					w.Header().Set("Content-Length", "32768")
				}
				w.WriteHeader(int(status.Load()))
				_ = json.NewEncoder(w).Encode(map[string]any{"code": code, "message": "not available", "retryable": true})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "retrieval", "type": "string"}}, "rows": [][]string{{`{"eligible":1,"candidates":1,"hits":[{"entity_id":"john"}],"exact":true}`}}})
		})
	}
	first := httptest.NewTLSServer(handler(0))
	second := httptest.NewTLSServer(handler(1))
	defer first.Close()
	defer second.Close()
	pool := func() *TenantReader {
		x, err := NewTenantReader([]string{first.URL, second.URL}, first.Client().Transport, "same-token", 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = x.Close() })
		return x
	}
	search := func(r *TenantReader) error {
		result, err := r.SearchTenantIndex(context.Background(), "members", TenantSearch{Vector: []float32{1, 0}})
		if err == nil && (len(result.Hits) != 1 || result.Hits[0].EntityID != "john") {
			t.Error("unexpected result")
		}
		return err
	}
	for _, blocked := range []int32{403, 429, 401} {
		status.Store(blocked)
		if search(pool()) == nil || count[1].Load() != 0 {
			t.Fatal("retried authorization failure or quota")
		}
	}
	truncated.Store(true)
	status.Store(403)
	if search(pool()) == nil || count[1].Load() != 0 {
		t.Fatal("retried truncated authorization denial")
	}
	truncated.Store(false)
	quota.Store(true)
	status.Store(503)
	if search(pool()) == nil || count[1].Load() != 0 {
		t.Fatal("retried unavailable quota ledger")
	}
	quota.Store(false)
	rejected := pool()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n := count[0].Load()
	if _, err := rejected.SearchTenant(ctx, "members", TenantSearch{Vector: []float32{1}}); err != context.Canceled || count[0].Load() != n || count[1].Load() != 0 {
		t.Fatal("retried canceled request", err)
	}
	if err := rejected.Close(); err != nil || search(rejected) == nil || count[0].Load() != n || count[1].Load() != 0 {
		t.Fatal("issued request after close", err)
	}
	for _, token := range []string{"", "   "} {
		if _, err := NewTenantReader([]string{first.URL}, nil, token, time.Second); err == nil {
			t.Fatal("allowed blank token")
		}
	}
	if _, err := NewTenantReader([]string{first.URL, first.URL + "/"}, nil, "token", time.Second); err == nil {
		t.Fatal("allowed duplicate origin")
	}
	status.Store(503)
	reader := pool()
	if err := search(reader); err != nil {
		t.Fatal(err)
	}
	firstCount := count[0].Load()
	if err := search(reader); err != nil || count[0].Load() != firstCount {
		t.Fatal("failed to remember healthy endpoint", err)
	}
	status.Store(200)
	checkTenantFailover(t, []string{first.URL, second.URL}, first.Client().Transport, "same-token", tenantProbe{
		Table: "members", Search: TenantSearch{Vector: []float32{1, 0}, K: 1, Exact: true},
		Expected: TenantResults{Eligible: 1, Candidates: 1, Exact: true, Hits: []TenantHit{{EntityID: "john"}}},
	})
	firstCount = count[0].Load()
	// Stop the preferred host, then restore access on the other endpoint.
	second.Close()
	if err := search(reader); err != nil || count[0].Load() != firstCount+1 {
		t.Fatal("connection failure did not recover", err)
	}
	if _, err := NewTenantReader([]string{strings.Replace(first.URL, "https", "http", 1)}, nil, "t", time.Second); err == nil {
		t.Fatal("allowed insecure origin")
	}
}

func TestTenantReaderHybridOrigins(t *testing.T) {
	roots := x509.NewCertPool()
	var calls [3]atomic.Int32
	var hosts []string
	for i, group := range []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024, tls.X25519} {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls[i].Add(1)
			if r.TLS.Version != tls.VersionTLS13 || r.TLS.CurveID != group || r.Header.Get("Authorization") != "Bearer probe" {
				t.Error("unexpected TLS session or tenant principal")
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []any{map[string]any{"name": "retrieval", "type": "string"}}, "rows": [][]string{{`{"eligible":1,"candidates":1,"hits":[{"entity_id":"john"}],"exact":true}`}}})
		}))
		server.TLS = &tls.Config{CurvePreferences: []tls.CurveID{group}}
		server.StartTLS()
		t.Cleanup(server.Close)
		roots.AddCert(server.Certificate())
		hosts = append(hosts, server.URL)
	}
	fixture := tenantProbe{
		Table: "members", Search: TenantSearch{Vector: []float32{1, 0}, K: 1, Exact: true},
		Expected: TenantResults{Eligible: 1, Candidates: 1, Exact: true, Hits: []TenantHit{{EntityID: "john"}}},
	}
	// Use the same outage simulation as the deployed probe with two distinct
	// negotiated groups. Both hops must return the same isolated result.
	client := NewHybridTLSHTTPClient(roots)
	defer client.CloseIdleConnections()
	checkTenantFailover(t, hosts[:2], client.Transport, "probe", fixture)
	if calls[0].Load() != 2 || calls[1].Load() != 1 {
		t.Fatal("expected both hybrid origins")
	}
	for _, i := range []int{0, 1, 2} {
		reader, err := NewTenantReader([]string{hosts[i]}, nil, "probe", 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		// Install the test CA before the first connection. Keep all other defaults.
		reader.owned.Transport.(*hybridTLSTransport).TLSClientConfig.RootCAs = roots
		_, err = reader.SearchTenantIndex(t.Context(), fixture.Table, fixture.Search)
		_ = reader.Close()
		if (err == nil) != (i != 2) {
			t.Fatalf("unexpected result for origin %d: %v", i, err)
		}
	}
	if calls[2].Load() != 0 {
		t.Fatal("classical-only endpoint received a request")
	}
}

type tenantProbe struct {
	Table    string        `json:"table"`
	Search   TenantSearch  `json:"search"`
	Expected TenantResults `json:"expected"`
}

// Block a single origin before sending any bytes. The other origin still
// uses the caller's TLS verification, credentials and server-side grants.
type tenantOutage struct {
	base     http.RoundTripper
	blocked  string
	attempts []string
}

func (o *tenantOutage) RoundTrip(req *http.Request) (*http.Response, error) {
	o.attempts = append(o.attempts, req.URL.Host)
	if req.URL.Host == o.blocked {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("simulated endpoint loss")}
	}
	return o.base.RoundTrip(req)
}

func checkTenantFailover(t *testing.T, hosts []string, base http.RoundTripper, token string, fixture tenantProbe) {
	t.Helper()
	if !fixture.Search.Exact || !fixture.Expected.Exact || len(fixture.Expected.Hits) == 0 {
		t.Fatal("provide a nonempty isolated reference result for exact search")
	}
	outage := &tenantOutage{base: base}
	reader, err := NewTenantReader(hosts, outage, token, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	a, _ := url.Parse(hosts[0])
	b, _ := url.Parse(hosts[1])
	// Start healthy, lose the preferred host, then reverse the outage.
	for i, want := range [][]string{{a.Host}, {a.Host, b.Host}, {b.Host, a.Host}} {
		outage.attempts = nil
		if i > 0 {
			outage.blocked = want[0]
		}
		got, err := reader.SearchTenantIndex(t.Context(), fixture.Table, fixture.Search)
		if err != nil {
			t.Fatalf("step %d failed (%T)", i, err)
		}
		if !reflect.DeepEqual(outage.attempts, want) || !reflect.DeepEqual(*got, fixture.Expected) {
			t.Fatalf("step %d did not follow the expected route or match the isolated tenant result", i)
		}
	}
}

// TestTenantDeployedFailover requires explicit, trusted operator inputs.
// It only searches and never changes server configuration or connectivity.
func TestTenantDeployedFailover(t *testing.T) {
	args := flag.Args()
	if len(args) == 0 || args[0] != "tenant-failover" {
		t.Skip("requires two trusted HTTPS origins and an isolated reference fixture")
	}
	if len(args) != 4 {
		t.Fatal("expected tenant-failover <origin-a> <origin-b> <fixture.json>")
	}
	data, err := os.ReadFile(args[3])
	if err != nil {
		t.Fatal(err)
	}
	var fixture tenantProbe
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal("invalid tenant failover fixture")
	}
	client := NewHybridTLSHTTPClient(nil)
	defer client.CloseIdleConnections()
	checkTenantFailover(t, args[1:3], client.Transport, os.Getenv("ANTFLY_TENANT_PROBE_TOKEN"), fixture)
}
