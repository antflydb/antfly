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
	"time"
)

// NewHybridTLSHTTPClient returns an HTTP client that requires HTTPS and hybrid
// ML-KEM key exchange. Pass it as Config.HTTPClient or to NewAntflyClient.
// A nil rootCAs uses the system certificate roots. The caller owns the returned
// client and can call CloseIdleConnections when it is no longer needed.
func NewHybridTLSHTTPClient(rootCAs *x509.CertPool) *http.Client {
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
			CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024},
			VerifyConnection: func(state tls.ConnectionState) error {
				if state.CurveID != tls.X25519MLKEM768 && state.CurveID != tls.SecP384r1MLKEM1024 {
					return errors.New("antfly hybrid TLS requires an ML-KEM key exchange")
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
