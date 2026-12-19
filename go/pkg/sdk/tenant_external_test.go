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
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTenantExternalACL(t *testing.T) {
	key := bytes.Repeat([]byte{'x'}, 32)
	payload := tenantACLRequest{
		Scope:    TenantACLScope{17, "alpha", "red", "basic:reader", "people", liveDomain},
		IssuedAt: time.Now().Unix(), Nonce: liveDomain[:32],
		Items: []TenantACLItem{{"a", liveSource, liveKey, "v1", "a", liveDomain, "published"}, {"b", liveSource, liveKey, "v1", "b", liveDomain, "published"}},
	}
	calls := 0
	handler, err := NewTenantACLHandler(17, key, func(_ context.Context, s TenantACLScope, items []TenantACLItem) (uint64, map[string]bool, error) {
		calls++
		items[0], items[1] = items[1], items[0]
		return 7, map[string]bool{"b": true}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"ok", "tampered", "old", "authority", "empty", "unsigned"} {
		q := payload
		switch scenario {
		case "old":
			q.IssuedAt -= 90
		case "authority":
			q.Scope.AuthorityID++
		case "empty":
			q.Items = nil
		}
		raw, _ := json.Marshal(q)
		mac := hmac.New(sha256.New, key)
		mac.Write(raw)
		tag := mac.Sum(nil)
		if scenario == "tampered" {
			raw = append(raw, ' ')
		}
		req := httptest.NewRequest("POST", "/v1/authorize", bytes.NewReader(raw))
		if scenario != "unsigned" {
			req.Header.Set(tenantACLHeader, hex.EncodeToString(tag))
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if scenario == "ok" {
			mac.Reset()
			mac.Write(tag)
			mac.Write(rec.Body.Bytes())
			if rec.Code != 200 || rec.Header().Get(tenantACLHeader) != hex.EncodeToString(mac.Sum(nil)) || rec.Body.String() != `{"revision":7,"allow":[false,true]}` {
				t.Fatal("decision", rec)
			}
		} else if rec.Code != 403 {
			t.Fatal(scenario, rec.Code)
		}
	}
	if calls != 1 {
		t.Fatal("untrusted requests reached the authority", calls)
	}
}

// The SDK process owns this loopback endpoint for the life of the probe.
// Only the last case changes local state, while the final upstream
// decision is in flight. The credential grant remains unchanged.
func testNativeExternalACL(t *testing.T, ctx context.Context, admin, reader *AntflyClient, scope TenantIndexScope, key string) {
	port := os.Getenv("ANTFLY_TENANT_ACL_TEST_PORT")
	if port == "" {
		return
	}
	const principal = "basic:tenant-reader"
	var calls, mode atomic.Int32
	var revoked atomic.Bool
	newHandler := NewTenantACLHandler
	if raw := os.Getenv("ANTFLY_TENANT_ACL_ENCRYPTION_KEY"); raw != "" {
		k, err := hex.DecodeString(raw)
		if err != nil {
			t.Fatal(err)
		}
		newHandler = func(id uint32, secret []byte, check TenantACLCheck) (http.Handler, error) {
			return NewEncryptedTenantACLHandler(id, secret, k, check)
		}
		t.Log("tenant_external_acl encrypted v2")
	}
	handler, err := newHandler(17, []byte(os.Getenv("ANTFLY_TENANT_ACL_SECRET")), func(_ context.Context, s TenantACLScope, items []TenantACLItem) (uint64, map[string]bool, error) {
		if s.TenantID != "alpha" || s.AudienceID != "red" || s.Collection != "handbook" || s.Principal != principal {
			return 0, nil, errors.New("wrong scope")
		}
		n := calls.Add(1)
		rev := uint64(7)
		allowed := map[string]bool{"a": true, "b": true, "r": true}
		for _, entry := range items {
			if entry.RecordKey != liveKey || entry.LocalID != entry.EvidenceID || entry.Revision != "v1" {
				return 0, nil, errors.New("wrong owner")
			}
		}
		switch mode.Load() {
		case 1:
			delete(allowed, "b")
			rev++
		case 2:
			if n >= 3 {
				rev++
			}
		case 3:
			if n >= 3 {
				delete(allowed, "b")
			}
		case 4:
			return 0, nil, errors.New("upstream unavailable")
		case 5:
			if n >= 2 {
				rev++
			}
		case 6:
			if n == 4 {
				// This callback precedes the last upstream reply. The server
				// must still observe the local withdrawal before delivery.
				doc := map[string]any{
					"source_id":             liveSource,
					"source":                map[string]string{"id": liveSource, "revision": "v1"},
					"permissions":           map[string]bool{"public": true},
					"knowledge_permissions": map[string]any{},
				}
				_, err := admin.Batch(ctx, liveTable, BatchRequest{Inserts: map[string]any{liveKey: doc}, SyncLevel: SyncLevelWrite})
				if err != nil {
					return 0, nil, err
				}
				revoked.Store(true)
			}
		}
		return rev, allowed, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:"+port)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	tableID := func(name string) uint64 {
		status, err := admin.GetTable(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		id, err := strconv.ParseUint(status.TableId, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	expiry := time.Now().Add(time.Hour).Unix()
	provider := &projectionFixture{authorityID: 17, maxEdits: 2, inputID: tableID(liveTable), catalogID: tableID(liveCatalog), deadline: expiry, allow: map[string]uint64{}}
	scope.Dimensions = 2
	scope.Generation = 10
	access := map[string]any{}
	permission := map[string]any{"public": true}
	add := func(ev TenantEvidence) {
		provider.events = append(provider.events, TenantContribution{scope.TenantID, scope.AudienceID, scope.Collection, 1, false, ev})
		provider.allow[ev.ID] = 1
		access[ev.ID] = permission
	}
	add(TenantEvidence{"a", liveNamespace + "person/alice", "Alice", []float32{0, 1}, nil})
	add(TenantEvidence{"b", liveNamespace + "person/alyxe", "Alyxe", []float32{1, 0}, nil})
	add(TenantEvidence{"r", liveNamespace + "org/root", "Root", []float32{-1, 0}, []string{liveNamespace + "person/alyxe"}})
	for i := range 254 {
		add(TenantEvidence{fmt.Sprintf("z%03d", i), liveNamespace + "person/alyxe", "Secret", []float32{1, 0}, nil})
	}
	insert := func(table, id string, doc any) {
		if _, err := admin.Batch(ctx, table, BatchRequest{Inserts: map[string]any{id: doc}, SyncLevel: SyncLevelWrite}); err != nil {
			t.Fatal(err)
		}
	}
	source := map[string]any{"id": liveSource, "table": liveTable, "acquisition_id": liveDomain, "status": "searchable", "published_revision": "approved", "valid_until": expiry}
	insert(liveCatalog, liveSource, map[string]any{"source": source, "permissions": permission, "published_revision": "approved"})
	insert(liveTable, liveKey, map[string]any{"source_id": liveSource, "source": map[string]string{"id": liveSource, "revision": "v1"}, "permissions": permission, "knowledge_permissions": access})
	pub, err := admin.StageTenantKnowledge(ctx, scope, provider)
	if err != nil {
		t.Fatal(err)
	}
	_, version, err := admin.publicationGrant(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := pub.Grant(ctx, principal, 1, version, time.Unix(expiry, 0))
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []int32{0, 1, 2, 3, 4, 5, 0, 6} {
		mode.Store(phase)
		calls.Store(0)
		got, err := reader.SearchTenantIndex(ctx, "tenant_docs", TenantSearch{Vector: []float32{1, 0}, K: 3, Exact: phase == 0})
		if phase >= 2 {
			if got != nil || err == nil || !strings.Contains(err.Error(), "42501") || calls.Load() == 0 {
				t.Fatalf("phase %d leaked %v err=%v calls=%d", phase, got, err, calls.Load())
			}
			continue
		}
		if err != nil || calls.Load() != 4 || got.Eligible != 2 || len(got.Hits) != 2 || got.Hits[0].Label != "Alice" || len(got.Hits[0].Evidence) != 2-int(phase) || len(got.Hits[0].Aliases) != 1-int(phase) {
			t.Fatalf("external ACL phase %d result=%+v err=%v calls=%d", phase, got, err, calls.Load())
		}
	}
	if !revoked.Load() || calls.Load() != 4 {
		t.Fatal("local withdrawal did not commit during final upstream check")
	}
	_, current, err := admin.publicationGrant(ctx, key)
	if err != nil || current != issued {
		t.Fatal("unexpected grant update", err)
	}
	t.Log("tenant_external_acl batches=2 upstream withdrawal, local withdrawal during final reply, release race, inconsistent revision and outage checked")
}

func TestEncryptedTenantACL(t *testing.T) {
	key := bytes.Repeat([]byte{'k'}, 32)
	enc := bytes.Repeat([]byte{'e'}, 32)
	calls := 0
	check := func(_ context.Context, s TenantACLScope, items []TenantACLItem) (uint64, map[string]bool, error) {
		calls++
		return 3, map[string]bool{"a": true}, nil
	}
	if _, err := NewEncryptedTenantACLHandler(17, key, key, check); err == nil {
		t.Fatal("reused key")
	}
	h, err := NewEncryptedTenantACLHandler(17, key, enc, check)
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(enc)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := json.Marshal(tenantACLRequest{
		Scope:    TenantACLScope{17, "alpha", "red", "basic:reader", "people", liveDomain},
		IssuedAt: time.Now().Unix(), Nonce: liveDomain[:32],
		Items: []TenantACLItem{{"a", liveSource, liveKey, "v1", "a", liveDomain, "published"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	wire := aead.Seal(nil, nil, plain, []byte("antfly/tenant-acl/v2/request"))
	bad := bytes.Clone(wire)
	bad[len(bad)-1] ^= 1
	for _, sample := range []struct {
		path   string
		body   []byte
		status int
	}{{"/v1/authorize", plain, 403}, {"/v2/authorize", plain, 403}, {"/v2/authorize", bad, 403}, {"/v2/authorize", wire, 200}} {
		req := httptest.NewRequest("POST", sample.path, bytes.NewReader(sample.body))
		mac := hmac.New(sha256.New, key)
		mac.Write(sample.body)
		tag := mac.Sum(nil)
		req.Header.Set(tenantACLHeader, hex.EncodeToString(tag))
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != sample.status {
			t.Fatal(res.Code, sample.status)
		}
		if res.Code == 200 {
			mac.Reset()
			mac.Write(tag)
			mac.Write(res.Body.Bytes())
			result, err := aead.Open(nil, nil, res.Body.Bytes(), []byte("antfly/tenant-acl/v2/response"))
			if err != nil || string(result) != `{"revision":3,"allow":[true]}` || res.Header().Get(tenantACLHeader) != hex.EncodeToString(mac.Sum(nil)) {
				t.Fatal("wrong decision", err)
			}
		}
	}
	if calls != 1 {
		t.Fatal("unexpected authority call count", calls)
	}
}
