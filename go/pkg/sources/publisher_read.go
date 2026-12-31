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

package sources

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"syscall"
	"time"
)

// Reissuing a published query starts another statement at a different cut.
// SearchIndexed already knows the mode. For callers passing BuildSearchQuery
// output directly to Query, inspect only the mode and only before a retry.
func publishedRead(ctx context.Context, query json.RawMessage) bool {
	if len(query) == 0 {
		return false
	}
	if scope, ok := ctx.Value(searchScopeKey{}).(*searchScope); ok {
		return scope.published
	}
	var request struct {
		Consistency struct {
			Mode string `json:"mode"`
		} `json:"consistency"`
	}
	return json.Unmarshal(query, &request) == nil && request.Consistency.Mode == "published"
}

// Only explicitly read-only operations enter this policy.
func (p *Publisher) callRead(ctx context.Context, method, path string, body any) ([]byte, error) {
	query, _ := body.(json.RawMessage)
	return retrySourceRead(ctx, query, func(wait context.Context) ([]byte, error) {
		return p.callContentType(wait, method, path, body, "application/json")
	})
}

func retrySourceRead(ctx context.Context, query json.RawMessage, read func(context.Context) ([]byte, error)) ([]byte, error) {
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for attempt := 0; ; attempt++ {
		if err := wait.Err(); err != nil {
			return nil, err
		}
		data, err := read(wait)
		if wait.Err() != nil {
			return nil, wait.Err()
		}
		if err == nil {
			return data, nil
		}
		if attempt >= 2 || !retryableSourceRead(err) || (attempt == 0 && publishedRead(ctx, query)) {
			return nil, err
		}
		delay := (100 * time.Millisecond) << attempt
		var status *PublishHTTPError
		if errors.As(err, &status) && !status.RetryAt.IsZero() {
			delay = max(delay, time.Until(status.RetryAt))
		}
		deadline, _ := wait.Deadline()
		if delay >= time.Until(deadline) {
			return nil, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-wait.Done():
			timer.Stop()
			return nil, wait.Err()
		case <-timer.C:
		}
	}
}

func transientReadStatus(status int) bool {
	switch status {
	case 408, 425, 429, 500, 502, 503, 504:
		return true
	}
	return false
}

func retryableSourceRead(err error) bool {
	var permanent *permanentQueryError
	if errors.As(err, &permanent) {
		return false
	}
	var status *PublishHTTPError
	if errors.As(err, &status) {
		return transientReadStatus(status.Status)
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var network net.Error
	return errors.As(err, &network) && network.Timeout()
}
