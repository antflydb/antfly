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
	"errors"
	"net"
	"net/http"
	"slices"
	"time"
)

// NewHybridTLSHTTPClient returns an HTTP client that requires HTTPS and hybrid
// ML-KEM key exchange. Pass it as Config.HTTPClient or to NewAntflyClient.
// A nil rootCAs uses the system certificate roots. The caller owns the returned
// client and can call CloseIdleConnections when it is no longer needed.
func NewHybridTLSHTTPClient(rootCAs *x509.CertPool) *http.Client {
	return newHybridTLSHTTPClient(rootCAs, []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024}, nil)
}

// NewMLKEM1024TLSHTTPClient returns an HTTP client that requires HTTPS,
// TLS 1.3 and the SecP384r1MLKEM1024 hybrid key exchange. It verifies the
// server's certificate using rootCAs or the system roots when rootCAs is nil.
// Pass it as Config.HTTPClient or to NewAntflyClient. The caller owns the
// returned client and can call CloseIdleConnections when it is no longer needed.
func NewMLKEM1024TLSHTTPClient(rootCAs *x509.CertPool) *http.Client {
	return newHybridTLSHTTPClient(rootCAs, []tls.CurveID{tls.SecP384r1MLKEM1024}, nil)
}

func newHybridTLSHTTPClient(rootCAs *x509.CertPool, groups []tls.CurveID, verifyPeer func(tls.ConnectionState) error) *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig: &tls.Config{
			RootCAs:          rootCAs,
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: slices.Clone(groups),
			VerifyConnection: func(state tls.ConnectionState) error {
				if !slices.Contains(groups, state.CurveID) {
					return errors.New("antfly hybrid TLS requires an allowed ML-KEM key exchange")
				}
				if verifyPeer != nil {
					return verifyPeer(state)
				}
				return nil
			},
		},
	}
	return &http.Client{Transport: &hybridTLSTransport{Transport: transport}}
}

type hybridTLSTransport struct {
	*http.Transport
}

func (t *hybridTLSTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme != "https" {
		return nil, errors.New("antfly hybrid TLS requires HTTPS")
	}
	return t.Transport.RoundTrip(request)
}
