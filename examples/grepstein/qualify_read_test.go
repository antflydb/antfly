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
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type interruptedQualificationBody struct{ closed bool }

func (*interruptedQualificationBody) Read([]byte) (int, error) { return 0, context.DeadlineExceeded }
func (b *interruptedQualificationBody) Close() error           { b.closed = true; return nil }

func TestQualificationRetriesBodyTimeoutOnSameSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		var first string
		interrupted := new(interruptedQualificationBody)
		client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			defer req.Body.Close()
			encoded, err := io.ReadAll(req.Body)
			if err != nil || req.Method != "POST" || req.URL.Path != "/query" || req.Header.Get("Prefer") != "retained-snapshot" {
				t.Fatal("invalid read", err)
			}
			if calls == 1 {
				first = string(encoded)
				return &http.Response{StatusCode: 200, Body: interrupted}, nil
			}
			if !interrupted.closed || string(encoded) != first || !strings.Contains(first, "pinned") {
				t.Fatal("lost snapshot, cursor or response body")
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})}
		raw, err := qualificationQuery(t.Context(), client, "https://example.invalid", map[string]any{"remote_snapshot": "pinned", "search_after": []string{"x"}}, http.Header{"Prefer": {"retained-snapshot"}})
		if err != nil || calls != 2 || string(raw) != "{}" {
			t.Fatal(calls, err)
		}
	})
}

func TestQualificationReadLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			err   error
			calls int
		}{
			{&net.OpError{Op: "read", Net: "tcp", Err: syscall.ETIMEDOUT}, 3},
			{io.ErrUnexpectedEOF, 3}, {context.DeadlineExceeded, 3}, {&corpusHTTPError{StatusCode: 524}, 3},
			{&corpusHTTPError{StatusCode: 409}, 1}, {&corpusHTTPError{StatusCode: 403}, 1},
			{&corpusHTTPError{StatusCode: 429, RetryAfter: time.Minute}, 1}, {errCorpusResponseTooLarge, 1},
			{context.Canceled, 1}, {errors.New("invalid response"), 1},
		} {
			calls := 0
			_, err := qualificationRead(t.Context(), func() ([]byte, error) { calls++; return nil, tc.err })
			if calls != tc.calls || !errors.Is(err, tc.err) {
				t.Fatalf("%v after %d calls", err, calls)
			}
		}
		start := time.Now()
		count := 0
		_, err := qualificationRead(t.Context(), func() ([]byte, error) {
			count++
			if count == 1 {
				return nil, &corpusHTTPError{StatusCode: 429, RetryAfter: time.Second}
			}
			return nil, nil
		})
		if err != nil || time.Since(start) != time.Second || count != 2 {
			t.Fatal("retry-after ignored", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(time.Millisecond, cancel)
		attempts := 0
		_, err = qualificationRead(ctx, func() ([]byte, error) { attempts++; return nil, io.ErrUnexpectedEOF })
		if attempts != 1 || !errors.Is(err, context.Canceled) {
			t.Fatal("retry after cancellation", err)
		}
	})
}

func TestQualificationDoesNotRetryConflictWithBrokenBody(t *testing.T) {
	calls := 0
	body := new(interruptedQualificationBody)
	client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusConflict, Body: body}, nil
	})}
	_, err := qualificationGet(t.Context(), client, "https://example.invalid/manifest")
	var conflict *corpusHTTPError
	if !errors.As(err, &conflict) || conflict.StatusCode != http.StatusConflict || calls != 1 || !body.closed {
		t.Fatal(calls, err)
	}
}

func TestQualificationJournalReadMustBindTheEntireWindow(t *testing.T) {
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "journal")
	synctest.Test(t, func(t *testing.T) {
		var checks verificationChecks
		calls := 0
		client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.URL.Path != "/tables/source/documents/pdf" {
				t.Fatalf("used unverified source: %s", req.URL.Path)
			}
			return nil, io.ErrUnexpectedEOF
		})}
		for page := 1; page <= 2; page++ {
			err := checks.check(t.Context(), client, "https://example.invalid/tables/source", "pdf", "version", nil, 1, 2, page, "words", "needs_review", reviewProof{})
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal(err)
			}
		}
		if err := checks.recheck(t.Context(), client); !errors.Is(err, io.ErrUnexpectedEOF) || calls != 3 {
			t.Fatal(calls, err)
		}
	})
}

func TestQualificationJournalRecheckUsesFinalVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return &http.Response{StatusCode: 200, Header: http.Header{"X-Antfly-Version": {"1"}}, Body: new(interruptedQualificationBody)}, nil
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"X-Antfly-Version": {"2"}}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})}
		checks := verificationChecks{versions: map[string]string{"https://example.invalid/journal": "1"}}
		if err := checks.recheck(t.Context(), client); err == nil || !strings.Contains(err.Error(), "review state changed") || calls != 2 {
			t.Fatal(calls, err)
		}
	})
}

func TestCredentialExpiredOnLastReceipt(t *testing.T) {
	checks := verificationChecks{versions: map[string]string{"https://example.invalid/journal": "7"}}
	client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})}
	if err := checks.recheck(t.Context(), client); !qualificationUnauthorized(err) {
		t.Fatalf("credential expiry lost during journal recheck: %v", err)
	}
}
