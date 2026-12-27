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

// Package hybridtls defines the shared key-exchange policy for SDK-owned connections.
package hybridtls

import (
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"slices"
	"time"
)

// Require configures an unused private transport. Retain certificate checks,
// private roots and any stricter caller-selected group restriction.
func Require(t *http.Transport) {
	cfg := t.TLSClientConfig
	if cfg == nil {
		cfg = &tls.Config{}
	}
	cfg.MinVersion = max(cfg.MinVersion, tls.VersionTLS13)
	groups := []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024}
	if len(cfg.CurvePreferences) > 0 {
		groups = slices.DeleteFunc(groups, func(g tls.CurveID) bool { return !slices.Contains(cfg.CurvePreferences, g) })
	}
	cfg.CurvePreferences = slices.Clone(groups)
	verify := cfg.VerifyConnection
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if !slices.Contains(groups, state.CurveID) {
			return errors.New("antfly hybrid TLS requires an allowed ML-KEM key exchange")
		}
		if verify != nil {
			return verify(state)
		}
		return nil
	}
	t.TLSClientConfig = cfg
}

// As with http.DefaultTransport, ordinary SDK clients share idle connections.
// Keep the TLS policy private and explicit HTTP origins usable for local fixtures.
var pool = NewTransport(nil)

func NewTransport(cfg *tls.Config) *http.Transport {
	t := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig:       cfg,
	}
	Require(t)
	return t
}

type sharedTransport struct{}

func (sharedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return pool.RoundTrip(r)
}

func DefaultClient() *http.Client {
	return &http.Client{Transport: sharedTransport{}, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		if via[len(via)-1].URL.Scheme == "https" && req.URL.Scheme != "https" {
			return http.ErrUseLastResponse
		}
		return nil
	}}
}
