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

//go:build go1.27

package sdk_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk"
	"github.com/antflydb/antfly/go/pkg/sdk/admin"
	"github.com/stretchr/testify/require"
)

func TestMLKEM1024MLDSA87TLSHTTPClient(t *testing.T) {
	pqKey := func(params mldsa.Parameters) crypto.Signer {
		key, err := mldsa.GenerateKey(params)
		require.NoError(t, err)
		return key
	}
	ca87, leaf87 := pqKey(mldsa.MLDSA87()), pqKey(mldsa.MLDSA87())
	ca65, leaf65 := pqKey(mldsa.MLDSA65()), pqKey(mldsa.MLDSA65())
	classical, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	for _, test := range []struct {
		name     string
		ca, leaf crypto.Signer
		allowed  bool
	}{
		{name: "ML-DSA-87 chain", ca: ca87, leaf: leaf87, allowed: true},
		{name: "ML-DSA-87 leaf with classical issuer", ca: classical, leaf: leaf87},
		{name: "classical leaf with ML-DSA-87 issuer", ca: ca87, leaf: classical},
		{name: "ML-DSA-65 issuer", ca: ca65, leaf: leaf87},
		{name: "ML-DSA-65 leaf", ca: ca87, leaf: leaf65},
		{name: "classical chain", ca: classical, leaf: classical},
	} {
		t.Run(test.name, func(t *testing.T) {
			certificate, root := tlsTestServerIdentity(t, test.ca, test.leaf)
			roots := x509.NewCertPool()
			roots.AddCert(root)
			var requests atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.TLS.CurveID != tls.SecP384r1MLKEM1024 {
					t.Error("expected hybrid ML-KEM-1024")
				}
				requests.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/admin/v1/standby/replication-slots" {
					_, _ = io.WriteString(w, `{"schema_version":1,"slots":[]}`)
					return
				}
				_, _ = io.WriteString(w, "[]")
			}))
			server.TLS = &tls.Config{
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
				Certificates:     []tls.Certificate{certificate},
			}
			server.StartTLS()
			t.Cleanup(server.Close)

			// Confirm Go accepts the chain with key-exchange-only enforcement.
			hybridClient := sdk.NewMLKEM1024TLSHTTPClient(roots)
			t.Cleanup(hybridClient.CloseIdleConnections)
			response, err := hybridClient.Get(server.URL)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			require.EqualValues(t, 1, requests.Load())

			strictHTTP := sdk.NewMLKEM1024MLDSA87TLSHTTPClient(roots)
			t.Cleanup(strictHTTP.CloseIdleConnections)
			client, err := sdk.NewClient(sdk.Config{BaseURL: server.URL, HTTPClient: strictHTTP})
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })
			standby, err := admin.NewStandbyClient(server.URL, strictHTTP)
			require.NoError(t, err)
			t.Cleanup(func() { _ = standby.Close() })
			_, dbErr := client.Antfly().ListTables(t.Context())
			_, standbyErr := standby.ListReplicationSlots(t.Context())
			if test.allowed {
				require.NoError(t, dbErr)
				require.NoError(t, standbyErr)
				require.EqualValues(t, 3, requests.Load())
				return
			}
			require.ErrorContains(t, dbErr, "requires an ML-DSA-87 server certificate chain")
			require.ErrorContains(t, standbyErr, "requires an ML-DSA-87 server certificate chain")
			require.EqualValues(t, 1, requests.Load())
		})
	}
}

func TestMLKEM1024MLDSA87TLSHTTPClientIssuerRollover(t *testing.T) {
	newIdentity := func() (tls.Certificate, *x509.Certificate) {
		issuer, err := mldsa.GenerateKey(mldsa.MLDSA87())
		require.NoError(t, err)
		leaf, err := mldsa.GenerateKey(mldsa.MLDSA87())
		require.NoError(t, err)
		return tlsTestServerIdentity(t, issuer, leaf)
	}
	oldCertificate, oldIssuer := newIdentity()
	newCertificate, newIssuer := newIdentity()
	var activeCertificate atomic.Pointer[tls.Certificate]
	activeCertificate.Store(&oldCertificate)
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS.CurveID != tls.SecP384r1MLKEM1024 {
			t.Error("expected hybrid ML-KEM-1024")
		}
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{oldCertificate},
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
				Certificates:     []tls.Certificate{*activeCertificate.Load()},
			}, nil
		},
	}
	server.StartTLS()
	t.Cleanup(server.Close)

	newClient := func(issuers ...*x509.Certificate) *http.Client {
		roots := x509.NewCertPool()
		for _, issuer := range issuers {
			roots.AddCert(issuer)
		}
		client := sdk.NewMLKEM1024MLDSA87TLSHTTPClient(roots)
		t.Cleanup(client.CloseIdleConnections)
		return client
	}
	checkRequest := func(client *http.Client) {
		// Test a fresh handshake at every stage of the rollover.
		client.CloseIdleConnections()
		response, err := client.Get(server.URL)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusNoContent, response.StatusCode)
	}
	overlap := newClient(oldIssuer, newIssuer)
	checkRequest(overlap)
	activeCertificate.Store(&newCertificate)
	checkRequest(overlap)

	replacementOnly := newClient(newIssuer)
	checkRequest(replacementOnly)
	replacementOnly.CloseIdleConnections()
	activeCertificate.Store(&oldCertificate)
	_, err := replacementOnly.Get(server.URL)
	var unknownIssuer x509.UnknownAuthorityError
	require.ErrorAs(t, err, &unknownIssuer)
	require.EqualValues(t, 3, requests.Load())
}

func tlsTestServerIdentity(t *testing.T, issuer, leaf crypto.Signer) (tls.Certificate, *x509.Certificate) {
	t.Helper()
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Antfly TLS test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, issuer.Public(), issuer)
	require.NoError(t, err)
	root, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	server := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    ca.NotBefore,
		NotAfter:     ca.NotAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, server, root, leaf.Public(), issuer)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leaf}, root
}
