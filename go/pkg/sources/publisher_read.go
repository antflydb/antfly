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
	"bytes"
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
	return retrySourceRead(ctx, query, func(wait context.Context, cancel context.CancelFunc) ([]byte, error) {
		return p.callContentType(wait, cancel, method, path, body, "application/json")
	})
}

func retrySourceRead(ctx context.Context, query json.RawMessage, read func(context.Context, context.CancelFunc) ([]byte, error)) ([]byte, error) {
	// Each attempt can interrupt its own error-body read. Keep one absolute
	// deadline across dispatches and backoff, independent of that cancellation.
	cutoff := time.Now().Add(30 * time.Second)
	for attempt := 0; ; attempt++ {
		wait, cancel := context.WithDeadline(ctx, cutoff)
		if err := wait.Err(); err != nil {
			cancel()
			return nil, err
		}
		data, err := read(wait, cancel)
		expired := wait.Err() == context.DeadlineExceeded
		cancel()
		if cause := ctx.Err(); cause != nil {
			return nil, cause
		}
		if expired {
			return nil, context.DeadlineExceeded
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
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// Preserve a negative decision even when a second retryable field follows it.
// Repeated fields and non-boolean values cannot authorize a replay.
type queryRetryFlag struct{ seen, allowed bool }

func (f *queryRetryFlag) UnmarshalJSON(raw []byte) error {
	f.allowed = !f.seen && bytes.Equal(raw, []byte("true"))
	f.seen = true
	return nil
}

func allowsQueryRetry(raw []byte, complete bool) bool {
	// A proxy may provide only the status and a Retry-After header. Once
	// bytes have arrived, do not trust a partial or oversized error envelope.
	if len(raw) == 0 {
		return true
	}
	if !complete {
		return false
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return true // Plain gateway errors carry no structured retry decision.
	}
	var fields struct {
		Retryable queryRetryFlag `json:"retryable"`
	}
	return json.Unmarshal(raw, &fields) == nil && (!fields.Retryable.seen || fields.Retryable.allowed)
}

func transientReadStatus(status int) bool {
	switch status {
	case 408, 425, 429, 500, 502, 503, 504:
		return true
	}
	return false
}

func retryForbidden(err error) bool {
	var decision interface{ AntflyRetryability() (bool, bool) }
	if !errors.As(err, &decision) {
		return false
	}
	retry, known := decision.AntflyRetryability()
	return known && !retry
}

func retryableSourceRead(err error) bool {
	if retryForbidden(err) {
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
