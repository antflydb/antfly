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

// Command tenant-authorizer bridges Antfly's node-local live ACL checks
// to an operator-selected HTTPS authorization service.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk"
	json "github.com/go-json-experiment/json"
)

type request struct {
	Scope sdk.TenantACLScope  `json:"scope"`
	Items []sdk.TenantACLItem `json:"items"`
}

type decision struct {
	Revision uint64   `json:"revision"`
	Allow    []string `json:"allow"`
}

func upstream(client *http.Client, endpoint, bearer string) (sdk.TenantACLCheck, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || bearer == "" {
		return nil, errors.New("expected an HTTPS authority URL without credentials or query and a dedicated bearer token")
	}
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return func(ctx context.Context, scope sdk.TenantACLScope, items []sdk.TenantACLItem) (uint64, map[string]bool, error) {
		body, err := json.Marshal(request{scope, items})
		if err != nil {
			return 0, nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Cache-Control", "no-store")
		response, err := transport.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return 0, nil, fmt.Errorf("authority returned HTTP %d", response.StatusCode)
		}
		const limit = 512 << 10
		data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
		var result decision
		if err != nil || len(data) > limit || json.Unmarshal(data, &result, json.RejectUnknownMembers(true)) != nil || result.Revision == 0 || result.Allow == nil || len(result.Allow) > len(items) {
			return 0, nil, errors.New("invalid authority decision")
		}
		allowed := make(map[string]bool, len(items))
		for _, item := range items {
			allowed[item.EvidenceID] = false
		}
		for _, id := range result.Allow {
			if selected, ok := allowed[id]; !ok || selected {
				return 0, nil, errors.New("unknown or duplicate evidence ID")
			}
			allowed[id] = true
		}
		return result.Revision, allowed, nil
	}, nil
}

func run() error {
	id := flag.Uint64("authority-id", 0, "pinned upstream authority ID")
	port := flag.Uint("port", 0, "loopback listener port")
	endpoint := flag.String("url", "", "upstream HTTPS authorization endpoint")
	timeout := flag.Duration("timeout", 1500*time.Millisecond, "upstream timeout")
	flag.Parse()
	if *port == 0 || *port > 65535 || *id == 0 || *id > 1<<32-1 || *timeout <= 0 || *timeout > 30*time.Second || flag.NArg() != 0 {
		return errors.New("invalid authority ID, port, timeout or arguments")
	}
	secret := os.Getenv("ANTFLY_TENANT_ACL_SECRET")
	token := os.Getenv("ANTFLY_TENANT_ACL_TOKEN")
	if token == secret {
		return errors.New("use separate upstream and node-local credentials")
	}
	client := sdk.NewHybridTLSHTTPClient(nil)
	defer client.CloseIdleConnections()
	client.Timeout = *timeout
	check, err := upstream(client, *endpoint, token)
	if err != nil {
		return err
	}
	var handler http.Handler
	if raw, present := os.LookupEnv("ANTFLY_TENANT_ACL_ENCRYPTION_KEY"); present {
		enc, decodeErr := hex.DecodeString(raw)
		if decodeErr != nil || raw == secret || raw == token || string(enc) == token {
			return errors.New("invalid or reused ACL encryption key")
		}
		handler, err = sdk.NewEncryptedTenantACLHandler(uint32(*id), []byte(secret), enc, check)
	} else {
		handler, err = sdk.NewTenantACLHandler(uint32(*id), []byte(secret), check)
	}
	if err != nil {
		return err
	}
	server := http.Server{
		Addr:    fmt.Sprintf("127.0.0.1:%d", *port),
		Handler: handler, ReadHeaderTimeout: time.Second, ReadTimeout: 3 * time.Second,
		WriteTimeout: *timeout + 4*time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	return server.ListenAndServe()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
