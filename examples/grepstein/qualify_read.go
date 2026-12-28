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
	"errors"
	"math/rand/v2"
	"net/http"
	"time"
)

// Retry one unopened page or manifest, never the walk. The caller may
// already have exported previous rows or appended issues. Reuse the exact
// cursor, snapshot and fields and keep all generation checks in the caller.
func qualificationGet(ctx context.Context, client *http.Client, endpoint string) ([]byte, error) {
	return qualificationGetHeaders(ctx, client, endpoint, nil)
}

func qualificationGetHeaders(ctx context.Context, client *http.Client, endpoint string, headers *http.Header) ([]byte, error) {
	return qualificationRead(ctx, func() ([]byte, error) {
		return corpusRequestHeaders(ctx, client, http.MethodGet, endpoint, nil, nil, headers)
	})
}

func qualificationQuery(ctx context.Context, client *http.Client, tableURL string, body map[string]any, headers http.Header) ([]byte, error) {
	return qualificationRead(ctx, func() ([]byte, error) {
		return corpusRequestHeaders(ctx, client, http.MethodPost, tableURL+"/query", body, headers, nil)
	})
}

func qualificationRead(ctx context.Context, read func() ([]byte, error)) ([]byte, error) {
	const maxAttempts = 3
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data, err := read()
		if err == nil {
			return data, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var response *corpusHTTPError
		gatewayTimeout := errors.As(err, &response) && (response.StatusCode == http.StatusRequestTimeout || response.StatusCode == 524)
		if attempt >= maxAttempts || (!gatewayTimeout && !transientCorpusError(err)) {
			return nil, err
		}
		// Respect server backpressure without parking a worker indefinitely.
		delay := (125 * time.Millisecond << (attempt - 1)) + rand.N(125*time.Millisecond)
		if response != nil && response.RetryAfter > delay {
			delay = response.RetryAfter
		}
		if deadline, ok := ctx.Deadline(); delay > 30*time.Second || (ok && time.Until(deadline) <= delay) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
}
