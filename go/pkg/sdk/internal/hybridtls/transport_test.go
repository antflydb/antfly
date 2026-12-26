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

package hybridtls

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestDefaultTransport(t *testing.T) {
	var requests atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("followed downgrade redirect") }))
	defer plain.Close()
	// This package runs the shared pool in isolation from the SDK clients.
	old := pool
	defer func() { pool = old }()
	for _, group := range []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024, tls.X25519} {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.TLS.Version != tls.VersionTLS13 || r.TLS.CurveID != group {
				t.Error("unexpected session")
			}
			http.Redirect(w, r, plain.URL, http.StatusFound)
		}))
		server.TLS = &tls.Config{CurvePreferences: []tls.CurveID{group}}
		server.StartTLS()
		t.Cleanup(server.Close)
		roots := x509.NewCertPool()
		roots.AddCert(server.Certificate())
		pool = NewTransport(&tls.Config{RootCAs: roots})
		resp, err := DefaultClient().Get(server.URL)
		if resp != nil {
			resp.Body.Close()
		}
		pool.CloseIdleConnections()
		if group == tls.X25519 {
			if err == nil {
				t.Fatal("accepted a classical connection")
			}
		} else if err != nil || resp.StatusCode != http.StatusFound {
			t.Fatalf("redirect from %v: %v", group, err)
		}
	}
	if requests.Load() != 2 {
		t.Fatal("unexpected request count", requests.Load())
	}
}
