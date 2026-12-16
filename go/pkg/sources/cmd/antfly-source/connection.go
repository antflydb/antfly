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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	sources "github.com/antflydb/antfly/go/pkg/sources"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

type connection struct {
	SourcesURL     string   `json:"sources_url,omitempty"`
	SourcesCommand []string `json:"sources_credential_command,omitempty"`
	URL            string   `json:"url"`
	Command        []string `json:"credential_command"`
	Proofs         bool     `json:"require_publication_proofs"`
}

func apiURL(raw string) string {
	u := strings.TrimRight(raw, "/")
	if u != "" && !strings.HasSuffix(u, "/db/v1") {
		u += "/db/v1"
	}
	return u
}

func activeConnection(raw string) (connection, error) {
	c := connection{URL: apiURL(raw)}
	if c.URL != "" {
		return c, sources.ValidateEndpoint(c.URL)
	}
	dir, err := sourceHome()
	if err != nil {
		return c, err
	}
	root := filepath.Dir(dir)
	name := os.Getenv("ANTFLY_PROFILE")
	if name == "" {
		current, err := os.Open(filepath.Join(root, "current"))
		if os.IsNotExist(err) {
			return c, nil
		}
		if err != nil {
			return c, err
		}
		defer current.Close()
		b, err := io.ReadAll(io.LimitReader(current, 257))
		if err != nil || len(b) > 256 {
			return c, errors.New("cannot read current Antfly profile")
		}
		name = strings.TrimSpace(string(b))
	}
	if !regexp.MustCompile("^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$").MatchString(name) {
		return c, errors.New("invalid Antfly profile name")
	}
	f, err := os.Open(filepath.Join(root, "profiles", name+".json"))
	if err != nil {
		return c, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(b) > 65536 {
		return c, errors.New("cannot read Antfly profile")
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if dec.Decode(&c) != nil || dec.Decode(new(any)) != io.EOF || len(c.Command) > 64 {
		return c, errors.New("invalid Antfly profile")
	}
	c.URL = apiURL(c.URL)
	return c, sources.ValidateEndpoint(c.URL)
}

type credentialTransport struct {
	connection
	mu    sync.Mutex
	token string
}

// Expose only Write so io.Copy cannot bypass the bound via bytes.Buffer.ReadFrom.
type boundedOutput struct{ buf bytes.Buffer }

func (b *boundedOutput) Write(p []byte) (int, error) {
	if len(p) > (1<<20)-b.buf.Len() {
		return 0, errors.New("credential output too large")
	}
	return b.buf.Write(p)
}

func (t *credentialTransport) credential(ctx context.Context, rejected string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.token != "" && t.token != rejected {
		return t.token, nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, t.Command[0], t.Command[1:]...)
	cmd.WaitDelay = time.Second
	var b boundedOutput
	cmd.Stdout = &b
	var result struct{ URL, Token string }
	if cmd.Run() != nil || json.Unmarshal(b.buf.Bytes(), &result) != nil || result.Token == "" || strings.ContainsAny(result.Token, "\r\n") {
		return "", errors.New("credential helper failed")
	}
	if result.URL != "" && apiURL(result.URL) != t.URL {
		return "", errors.New("credential endpoint changed")
	}
	t.token = result.Token
	return t.token, nil
}

func (t *credentialTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasPrefix(req.URL.String(), t.URL+"/") {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, errors.New("unexpected publisher endpoint")
	}
	token, err := t.credential(req.Context(), "")
	if err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	send := func(token string, body io.ReadCloser) (*http.Response, error) {
		r := req.Clone(req.Context())
		r.Body = body
		r.Header.Set("Authorization", "Bearer "+token)
		return http.DefaultTransport.RoundTrip(r)
	}
	resp, err := send(token, req.Body)
	if err != nil || resp.StatusCode != 401 || req.Body != nil && req.GetBody == nil {
		return resp, err
	}
	resp.Body.Close()
	token, err = t.credential(req.Context(), token)
	if err != nil {
		return nil, err
	}
	var body io.ReadCloser
	if req.GetBody != nil {
		body, err = req.GetBody()
		if err != nil {
			return nil, err
		}
	}
	return send(token, body)
}

func (c connection) publisher(endpoint string) *sources.Publisher {
	return &sources.Publisher{Endpoint: endpoint, Client: &http.Client{Timeout: time.Minute, Transport: &credentialTransport{connection: c}}}
}
