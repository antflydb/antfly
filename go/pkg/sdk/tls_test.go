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

/*
Copyright 2026 The Antfly Contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sdk

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHybridTLSHTTPClientKeyExchange(t *testing.T) {
	for _, test := range []struct {
		name       string
		group      tls.CurveID
		maxVersion uint16
		strict     bool
		allowed    bool
	}{
		{name: "X25519MLKEM768", group: tls.X25519MLKEM768, allowed: true},
		{name: "SecP384r1MLKEM1024", group: tls.SecP384r1MLKEM1024, allowed: true},
		{name: "classical TLS 1.3", group: tls.X25519},
		{name: "TLS 1.2", group: tls.X25519, maxVersion: tls.VersionTLS12},
		{name: "strict ML-KEM-1024", group: tls.SecP384r1MLKEM1024, strict: true, allowed: true},
		{name: "strict rejects ML-KEM-768", group: tls.X25519MLKEM768, strict: true},
		{name: "strict rejects classical", group: tls.X25519, strict: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.TLS.CurveID != test.group {
					t.Errorf("negotiated %v, want %v", r.TLS.CurveID, test.group)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, "[]")
			}))
			server.TLS = &tls.Config{CurvePreferences: []tls.CurveID{test.group}, MaxVersion: test.maxVersion}
			server.StartTLS()
			t.Cleanup(server.Close)

			roots := x509.NewCertPool()
			roots.AddCert(server.Certificate())
			newHTTPClient := NewHybridTLSHTTPClient
			if test.strict {
				newHTTPClient = NewMLKEM1024TLSHTTPClient
			}
			httpClient := newHTTPClient(roots)
			t.Cleanup(httpClient.CloseIdleConnections)
			client, err := NewClient(Config{BaseURL: server.URL, HTTPClient: httpClient})
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			_, err = client.Antfly().ListTables(t.Context())
			if test.allowed {
				require.NoError(t, err)
				require.EqualValues(t, 1, requests.Load())
				return
			}
			require.Error(t, err)
			require.Zero(t, requests.Load())
		})
	}
}

func TestHybridTLSHTTPClientRejectsPlaintextAndUntrustedPeers(t *testing.T) {
	var plaintextRequests atomic.Int32
	plaintext := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		plaintextRequests.Add(1)
	}))
	t.Cleanup(plaintext.Close)
	var tlsRequests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tlsRequests.Add(1)
		http.Redirect(w, r, plaintext.URL, http.StatusTemporaryRedirect)
	}))
	server.TLS = &tls.Config{CurvePreferences: []tls.CurveID{tls.X25519MLKEM768}}
	server.StartTLS()
	t.Cleanup(server.Close)

	untrusted := NewHybridTLSHTTPClient(x509.NewCertPool())
	t.Cleanup(untrusted.CloseIdleConnections)
	_, err := untrusted.Get(server.URL)
	require.Error(t, err)
	require.Zero(t, tlsRequests.Load())

	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client := NewHybridTLSHTTPClient(roots)
	t.Cleanup(client.CloseIdleConnections)
	_, err = client.Get(plaintext.URL)
	require.ErrorContains(t, err, "requires HTTPS")
	require.Zero(t, plaintextRequests.Load())

	_, err = client.Get(server.URL)
	require.ErrorContains(t, err, "requires HTTPS")
	require.EqualValues(t, 1, tlsRequests.Load())
	require.Zero(t, plaintextRequests.Load())
}
