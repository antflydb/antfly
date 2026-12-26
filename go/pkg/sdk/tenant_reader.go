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
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// TenantReader fails over only one-shot scoped reads. Every endpoint must
// serve the same cluster, grant authority and policy generations. Never
// put an untrusted, older or differently configured endpoint in this list.
type TenantReader struct {
	clients   []*AntflyClient
	preferred atomic.Uint32
	closed    atomic.Bool
	timeout   time.Duration
	owned     *http.Client
}

// NewTenantReader authenticates every attempt with the same bearer token.
// A nil transport requires hybrid TLS. A supplied transport owns TLS policy.
// Hosts are trusted operator configuration, never supplied by a query.
func NewTenantReader(hosts []string, transport http.RoundTripper, token string, perHost time.Duration) (*TenantReader, error) {
	token = strings.TrimSpace(token)
	if len(hosts) == 0 || len(hosts) > 16 || token == "" || perHost <= 0 {
		return nil, errors.New("invalid tenant reader configuration")
	}
	reader := &TenantReader{timeout: perHost}
	h := &http.Client{Transport: transport}
	if transport == nil {
		h = NewHybridTLSHTTPClient(nil)
		reader.owned = h
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	seen := map[string]bool{}
	for _, host := range hosts {
		u, err := url.Parse(host)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || seen[strings.ToLower(u.Host)] || u.Path != "" && u.Path != "/" {
			_ = reader.Close()
			return nil, errors.New("tenant reader needs distinct trusted HTTPS origins")
		}
		seen[strings.ToLower(u.Host)] = true
		client, err := NewAntflyClientWithToken(host, h, token)
		if err != nil {
			_ = reader.Close()
			return nil, err
		}
		reader.clients = append(reader.clients, client)
	}
	return reader, nil
}

// Close stops new requests on each SDK client. The caller retains ownership
// of the supplied transport and its idle connections.
func (r *TenantReader) Close() error {
	if r == nil || r.closed.Swap(true) {
		return nil
	}
	var err error
	for _, client := range r.clients {
		err = errors.Join(err, client.Close())
	}
	if r.owned != nil {
		r.owned.CloseIdleConnections()
	}
	return err
}

func transientTenantRead(err error) bool {
	var sql *SQLExecutionError
	if errors.As(err, &sql) {
		// A quota rejection or loss of grant authority is conclusive.
		return sql.CatalogReceipt == nil && sql.Diagnostic.Code != "53300" && sql.Diagnostic.Code != "42501" && sql.Diagnostic.Retryable && (sql.StatusCode == 502 || sql.StatusCode == 503 || sql.StatusCode == 504)
	}
	// Once the server sent headers, a truncated diagnostic may still
	// represent a denial. Only retry transport failures before headers
	// (http.Client.Do wraps these in *url.Error).
	var transport *url.Error
	if !errors.As(err, &transport) {
		return false
	}
	var network *net.OpError
	return errors.As(transport.Err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded)
}

func (r *TenantReader) read(ctx context.Context, table string, search TenantSearch, indexed bool) (*TenantResults, error) {
	if r == nil || len(r.clients) == 0 {
		return nil, errors.New("missing tenant endpoints")
	}
	start := r.preferred.Load()
	var last error
	for offset := range r.clients {
		if r.closed.Load() {
			return nil, errors.New("tenant reader closed")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		i := (int(start) + offset) % len(r.clients)
		op := r.clients[i].SearchTenant
		if indexed {
			op = r.clients[i].SearchTenantIndex
		}
		attempt, cancel := context.WithTimeout(ctx, r.timeout)
		result, err := op(attempt, table, search)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil {
			r.preferred.CompareAndSwap(start, uint32(i))
			return result, nil
		}
		if !transientTenantRead(err) {
			return nil, err
		}
		last = err
	}
	return nil, last
}

func (r *TenantReader) SearchTenant(ctx context.Context, table string, search TenantSearch) (*TenantResults, error) {
	return r.read(ctx, table, search, false)
}

func (r *TenantReader) SearchTenantIndex(ctx context.Context, table string, search TenantSearch) (*TenantResults, error) {
	return r.read(ctx, table, search, true)
}
