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

package admin

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk"
)

type admissionTransport func(*http.Request) (*http.Response, error)

func (f admissionTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestInternalAdmissionRetainsBodyUntilDecodeAndKeepsBorrowedTransport(t *testing.T) {
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	entered := make(chan struct{})
	var calls atomic.Int32
	borrowed := &http.Client{Transport: admissionTransport(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(entered)
			return &http.Response{StatusCode: 200, Body: reader, Header: make(http.Header)}, nil
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody, Header: make(http.Header)}, nil
	})}
	client, err := NewInternalClientWithAdmission("http://admin", borrowed, &sdk.RequestAdmissionConfig{MaxConcurrentRequests: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	done := make(chan error, 1)
	go func() { _, err := client.GetMetadataStatusContext(context.Background()); done <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("status did not start")
	}
	err = client.AddMetadataPeerContext(context.Background(), 2, "raft://node-2")
	var capacity *sdk.ClientCapacityError
	if !errors.As(err, &capacity) || capacity.Reason != "queue_full" || capacity.RequestSent {
		t.Fatalf("held response did not retain capacity: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatal("refused mutation was sent")
	}
	if _, err := io.WriteString(writer, `{"raft_status":{"leader_id":1,"voters":{"1":"raft://node-1"}}}`); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("status did not finish")
	}
	if err := client.RemoveMetadataPeerContext(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.AddMetadataPeer(3, "raft://node-3"); !errors.As(err, &capacity) || capacity.Reason != "client_closed" {
		t.Fatalf("closed client: %v", err)
	}
	req, _ := http.NewRequest("GET", "http://admin/borrowed", nil)
	response, err := borrowed.Do(req)
	if err != nil {
		t.Fatalf("borrowed transport closed: %v", err)
	}
	response.Body.Close()
}

func TestInternalAdmissionSharesOriginalQueueDeadlineForEveryOperation(t *testing.T) {
	operations := map[string]func(*InternalClient, context.Context) error{
		"status": func(c *InternalClient, ctx context.Context) error {
			_, err := c.GetMetadataStatusContext(ctx)
			return err
		},
		"add": func(c *InternalClient, ctx context.Context) error {
			return c.AddMetadataPeerContext(ctx, 2, "raft://node-2")
		},
		"remove": func(c *InternalClient, ctx context.Context) error { return c.RemoveMetadataPeerContext(ctx, 2) },
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			next := &http.Client{Transport: admissionTransport(func(*http.Request) (*http.Response, error) {
				calls.Add(1)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("held")), Header: make(http.Header)}, nil
			})}
			shared, err := sdk.NewBoundedHTTPClient(next, &sdk.RequestAdmissionConfig{MaxConcurrentRequests: 1, MaxQueuedRequests: 1, MaxQueueWait: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer shared.Close()
			client, err := NewInternalClientWithAdmission("http://admin", shared, nil)
			if err != nil {
				t.Fatal(err)
			}
			req, _ := http.NewRequest("GET", "http://admin/held", nil)
			held, err := shared.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Body.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			err = operation(client, ctx)
			var capacity *sdk.ClientCapacityError
			if !errors.As(err, &capacity) || !errors.Is(err, context.DeadlineExceeded) || capacity.RequestSent || capacity.Reason != "deadline_exceeded" {
				t.Fatalf("queued operation lost original deadline: %v", err)
			}
			if calls.Load() != 1 {
				t.Fatalf("queued operation sent: %d", calls.Load())
			}
		})
	}
}

func TestInternalAdmissionRejectsInvalidPolicyAndNeverStacksSharedQueues(t *testing.T) {
	if _, err := NewInternalClientWithAdmission("http://admin", nil, &sdk.RequestAdmissionConfig{}); err == nil {
		t.Fatal("accepted zero active capacity")
	}
	shared, err := sdk.NewBoundedHTTPClient(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	if _, err := NewInternalClientWithAdmission("http://admin", shared, &sdk.RequestAdmissionConfig{MaxConcurrentRequests: 1}); err == nil {
		t.Fatal("stacked a second queue")
	}
	client, err := NewInternalClientWithAdmission("http://admin", shared, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest("GET", "http://admin/shared", nil)
	_, err = shared.Do(req)
	var capacity *sdk.ClientCapacityError
	if !errors.As(err, &capacity) || capacity.Reason != "client_closed" {
		t.Fatalf("did not share lifecycle: %v", err)
	}
}

func TestInternalOwnedClientDoesNotRedirectMutations(t *testing.T) {
	for _, borrowed := range []bool{false, true} {
		t.Run(map[bool]string{false: "owned", true: "borrowed"}[borrowed], func(t *testing.T) {
			var original, redirected atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					redirected.Add(1)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				original.Add(1)
				http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
			}))
			defer server.Close()
			var next *http.Client
			if borrowed {
				next = server.Client()
			}
			client := NewInternalClient(server.URL, next)
			defer client.Close()
			err := client.AddMetadataPeer(2, "raft://node-2")
			if original.Load() != 1 {
				t.Fatalf("sent %d original requests", original.Load())
			}
			if borrowed {
				if err != nil || redirected.Load() != 1 {
					t.Fatalf("caller redirect policy changed: %v, redirects %d", err, redirected.Load())
				}
			} else if err == nil || redirected.Load() != 0 {
				t.Fatalf("owned client replayed mutation: %v, redirects %d", err, redirected.Load())
			}
		})
	}
}

func TestStandbyAdmissionRetainsCapacityUntilDecode(t *testing.T) {
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	entered := make(chan struct{})
	var calls atomic.Int32
	borrowed := &http.Client{Timeout: time.Second, Transport: admissionTransport(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		switch req.URL.Path {
		case StandbyPrimaryStatusPath:
			if _, ok := req.Context().Deadline(); !ok {
				return nil, errors.New("missing operation deadline")
			}
			close(entered)
			return &http.Response{StatusCode: 200, Body: reader, Header: http.Header{"Content-Type": {"application/json"}}}, nil
		default:
			return &http.Response{StatusCode: 204, Body: http.NoBody, Header: make(http.Header)}, nil
		}
	})}
	shared, err := sdk.NewBoundedHTTPClient(borrowed, &sdk.RequestAdmissionConfig{MaxConcurrentRequests: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	client, err := NewStandbyClientWithAdmission("http://standby-single-owner", shared, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin, err := NewInternalClientWithAdmission("http://standby-single-owner", shared, nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := client.PrimaryStatusResponse(context.Background(), nil); done <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("standby request did not reach its endpoint")
	}
	err = admin.RemoveMetadataPeerContext(context.Background(), 2)
	var capacity *sdk.ClientCapacityError
	if !errors.As(err, &capacity) || capacity.Reason != "queue_full" || capacity.RequestSent {
		t.Fatalf("negotiated response released admission before decoding: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("refused peer mutation was sent: %d", calls.Load())
	}
	if _, err := io.WriteString(writer, standbyGeneratedPrimaryStatusJSON()); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("status did not finish")
	}
	if err := admin.RemoveMetadataPeerContext(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
}

func TestStandbyOwnedClientDoesNotRedirectMutations(t *testing.T) {
	for _, borrowed := range []bool{false, true} {
		t.Run(map[bool]string{false: "owned", true: "borrowed"}[borrowed], func(t *testing.T) {
			var redirected atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					redirected.Add(1)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
			}))
			defer server.Close()
			var next *http.Client
			if borrowed {
				next = server.Client()
			}
			client, err := NewStandbyClient(server.URL, next)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			_, err = client.CreateReplicationSlot(context.Background(), ReplicationSlotCreateRequest{SlotName: "standby-a", InitialLsn: 7})
			if !borrowed && (err == nil || redirected.Load() != 0) {
				t.Fatalf("owned client redirected mutation: %v, count %d", err, redirected.Load())
			}
			if borrowed && redirected.Load() != 1 {
				t.Fatalf("caller redirect policy changed: count %d", redirected.Load())
			}
		})
	}
}

func TestOwnedInternalClientUsesDirectClusterTransport(t *testing.T) {
	previous := http.DefaultTransport
	proxyCalled := atomic.Bool{}
	global := &http.Transport{Proxy: func(*http.Request) (*url.URL, error) {
		proxyCalled.Store(true)
		return nil, errors.New("unexpected process proxy")
	}}
	http.DefaultTransport = global
	defer func() { http.DefaultTransport = previous }()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	for _, policy := range []*sdk.RequestAdmissionConfig{nil, {MaxConcurrentRequests: 1}} {
		client, err := NewInternalClientWithAdmission(server.URL, nil, policy)
		if err != nil {
			t.Fatal(err)
		}
		err = client.AddMetadataPeer(2, "raft://node-2")
		_ = client.Close()
		if err != nil || proxyCalled.Load() {
			t.Fatalf("internal request used global transport: %v", err)
		}
	}
}
