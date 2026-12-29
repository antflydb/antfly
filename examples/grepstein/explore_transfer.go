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
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

var errQueryBodyStalled = errors.New("search response stopped transferring")

// Only replay internally constructed full-text searches. A read containing
// embeddings may incur inference charges. A traversal can own a snapshot.
// Neither of those paths, nor mutations, may enter this retry loop.
func explorerSearch(ctx context.Context, client *http.Client, table string, payload map[string]any) (json.RawMessage, error) {
	return explorerSearchWithIdle(ctx, client, table, payload, 5*time.Second)
}

// Fail closed when Explorer learns a new query shape. This helper is
// private to the query builders above, never arbitrary API request bodies.
func replayableSearch(payload map[string]any) bool {
	if payload["full_text_search"] == nil {
		return false
	}
	for field := range payload {
		switch field {
		case "full_text_search", "full_text_index", "filter_query", "hierarchy", "highlight",
			"fields", "limit", "offset", "timeout_ms":
		default:
			return false
		}
	}
	return true
}

func explorerSearchWithIdle(ctx context.Context, client *http.Client, table string, payload map[string]any, idle time.Duration) (json.RawMessage, error) {
	endpoint := table + "/query"
	if !replayableSearch(payload) {
		return corpusRequestWithContext(ctx, client, http.MethodPost, endpoint, payload)
	}
	// The caller deadline and client budget are shared by both attempts.
	if client.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, client.Timeout)
		defer cancel()
	}
	data, err := corpusAttempt(ctx, client, http.MethodPost, endpoint, payload, nil, nil, idle)
	if errors.Is(err, errQueryBodyStalled) && ctx.Err() == nil {
		data, err = corpusAttempt(ctx, client, http.MethodPost, endpoint, payload, nil, nil, idle)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return corpusJSON(endpoint, data, err)
}

// A transfer is idle only when no bytes arrive. The watch starts after
// successful headers. Cancel the request to unblock net/http without
// disturbing concurrent HTTP/2 streams or racing a Close with a Read.
type queryBody struct {
	io.Reader
	mu     sync.Mutex
	last   time.Time
	idle   time.Duration
	cancel context.CancelCauseFunc
	timer  *time.Timer
}

func watchQueryBody(input io.Reader, idle time.Duration, cancel context.CancelCauseFunc) *queryBody {
	w := &queryBody{Reader: input, idle: idle, cancel: cancel, last: time.Now()}
	w.mu.Lock()
	w.timer = time.AfterFunc(idle, w.check)
	w.mu.Unlock()
	return w
}

func (w *queryBody) Read(buf []byte) (int, error) {
	n, err := w.Reader.Read(buf)
	if n > 0 {
		w.mu.Lock()
		w.last = time.Now()
		w.mu.Unlock()
	}
	return n, err
}

func (w *queryBody) check() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.timer == nil {
		return
	}
	if left := w.idle - time.Since(w.last); left > 0 {
		w.timer.Reset(left)
		return
	}
	w.cancel(errQueryBodyStalled)
}

func (w *queryBody) stop() {
	w.mu.Lock()
	w.timer.Stop()
	w.timer = nil
	w.mu.Unlock()
}
