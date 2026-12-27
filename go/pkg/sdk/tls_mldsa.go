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

package sdk

import (
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
)

// NewMLKEM1024MLDSA87TLSHTTPClient returns an HTTPS client that requires
// TLS 1.3, SecP384r1MLKEM1024 and an ML-DSA-87 server identity. Go's normal
// hostname and certificate verification must produce a chain with ML-DSA-87
// keys throughout and ML-DSA-87 signatures on each link up to the trust anchor.
// A nil rootCAs uses the system roots. The caller owns the returned client
// and can call CloseIdleConnections when it is no longer needed.
func NewMLKEM1024MLDSA87TLSHTTPClient(rootCAs *x509.CertPool) *http.Client {
	return newHybridTLSHTTPClient(rootCAs, []tls.CurveID{tls.SecP384r1MLKEM1024}, verifyMLDSA87Peer)
}

func verifyMLDSA87Peer(state tls.ConnectionState) error {
	for _, chain := range state.VerifiedChains {
		if isMLDSA87Chain(chain) {
			return nil
		}
	}
	return errors.New("antfly strict TLS requires an ML-DSA-87 server certificate chain")
}

func isMLDSA87Chain(chain []*x509.Certificate) bool {
	for i, cert := range chain {
		key, ok := cert.PublicKey.(*mldsa.PublicKey)
		if !ok || key.Parameters() != mldsa.MLDSA87() {
			return false
		}
		// Trust anchors are authenticated by the configured root pool.
		if i < len(chain)-1 && cert.SignatureAlgorithm != x509.MLDSA87 {
			return false
		}
	}
	return len(chain) > 0
}
