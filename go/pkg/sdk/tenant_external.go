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
	"io"
	"net/http"
	"time"
)

// TenantACLScope identifies the authenticated reader and the immutable
// publication selected by the credential grant.
type TenantACLScope struct {
	AuthorityID uint32 `json:"authority_id"`
	TenantID    string `json:"tenant_id"`
	AudienceID  string `json:"audience_id"`
	Principal   string `json:"principal"`
	Collection  string `json:"collection"`
	Digest      string `json:"digest"`
}

// TenantACLItem identifies exactly one mention of one source record.
type TenantACLItem struct {
	EvidenceID    string `json:"evidence_id"`
	SourceID      string `json:"source_id"`
	RecordKey     string `json:"record_key"`
	Revision      string `json:"revision"`
	LocalID       string `json:"local_id"`
	AcquisitionID string `json:"acquisition_id"`
	Publication   string `json:"publication"`
}

// TenantACLCheck reads the upstream authority directly. Return a positive,
// non-reused policy revision shared by all batches of the same scope, and
// the permitted evidence IDs. Missing IDs are denied. Calls can be concurrent.
type TenantACLCheck func(context.Context, TenantACLScope, []TenantACLItem) (uint64, map[string]bool, error)

type tenantACLRequest struct {
	Scope    TenantACLScope  `json:"scope"`
	IssuedAt int64           `json:"issued_at"`
	Nonce    string          `json:"nonce"`
	Items    []TenantACLItem `json:"items"`
}

const tenantACLHeader = "X-Antfly-ACL-MAC"

// NewTenantACLHandler builds the node-local authorization endpoint. Serve
// only on 127.0.0.1, with the same dedicated secret and ID as this node.
// Do not use the gateway signing key or expose this listener to clients.
func NewTenantACLHandler(authorityID uint32, secret []byte, check TenantACLCheck) (http.Handler, error) {
	return newTenantACLHandler(authorityID, secret, nil, check)
}

// NewEncryptedTenantACLHandler serves only /v2/authorize. encryptionKey is
// an independent random 32-byte key. The listener must remain node-local.
func NewEncryptedTenantACLHandler(authorityID uint32, secret, encryptionKey []byte, check TenantACLCheck) (http.Handler, error) {
	if len(encryptionKey) != 32 || bytes.Equal(encryptionKey, secret) || string(secret) == hex.EncodeToString(encryptionKey) {
		return nil, errors.New("expected an independent 32-byte ACL encryption key")
	}
	block, err := aes.NewCipher(encryptionKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return newTenantACLHandler(authorityID, secret, aead, check)
}

func newTenantACLHandler(authorityID uint32, secret []byte, aead cipher.AEAD, check TenantACLCheck) (http.Handler, error) {
	if authorityID == 0 || len(secret) < 32 || check == nil {
		return nil, errors.New("invalid tenant authority configuration")
	}
	path := "/v1/authorize"
	limit := int64(1 << 20)
	if aead != nil {
		path = "/v2/authorize"
		limit += int64(aead.Overhead())
	}
	key := bytes.Clone(secret)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost || r.URL.Path != path || r.URL.RawQuery != "" || len(r.Header.Values(tenantACLHeader)) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		tag, err := hex.DecodeString(r.Header.Get(tenantACLHeader))
		mac := hmac.New(sha256.New, key)
		mac.Write(raw)
		if err != nil || !hmac.Equal(tag, mac.Sum(nil)) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if aead != nil {
			raw, err = aead.Open(nil, nil, raw, []byte("antfly/tenant-acl/v2/request"))
			if err != nil {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		var query tenantACLRequest
		now := time.Now().Unix()
		if json.Unmarshal(raw, &query) != nil || query.Scope.AuthorityID != authorityID || query.IssuedAt < now-30 || query.IssuedAt > now+30 ||
			len(query.Nonce) != 32 || len(query.Items) == 0 || len(query.Items) > 256 || query.Scope.Principal == "" ||
			!tenantKeyValid(query.Scope.TenantID) || !tenantKeyValid(query.Scope.AudienceID) || !tenantKeyValid(query.Scope.Collection) || !validPublicationDigest(query.Scope.Digest) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		// Preserve the order even if the provider internally sorts its batch.
		ids := make([]string, len(query.Items))
		for i, item := range query.Items {
			if !tenantKeyValid(item.EvidenceID) || !liveSourcePattern.MatchString(item.SourceID) || item.RecordKey == "" || item.LocalID == "" || item.Revision == "" || item.Publication == "" || !validPublicationDigest(item.AcquisitionID) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			ids[i] = item.EvidenceID
		}
		rev, allowed, err := check(r.Context(), query.Scope, query.Items)
		if err != nil || rev == 0 || r.Context().Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		// A signed answer authorizes only this nonce, scope and batch.
		decisions := make([]bool, len(ids))
		for i, id := range ids {
			decisions[i] = allowed[id]
		}
		reply, err := json.Marshal(struct {
			Revision uint64 `json:"revision"`
			Allow    []bool `json:"allow"`
		}{rev, decisions})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		contentType := "application/json"
		if aead != nil {
			reply = aead.Seal(nil, nil, reply, []byte("antfly/tenant-acl/v2/response"))
			contentType = "application/octet-stream"
		}
		mac.Reset()
		mac.Write(tag)
		mac.Write(reply)
		w.Header().Set(tenantACLHeader, hex.EncodeToString(mac.Sum(nil)))
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(reply)
	}), nil
}
