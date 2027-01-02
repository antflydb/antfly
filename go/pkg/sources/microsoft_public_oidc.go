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
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources/internal/httpresponse"
	"github.com/coreos/go-oidc/v3/oidc"
)

type microsoftPublicTransport struct{ base http.RoundTripper }

func (t microsoftPublicTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" || r.URL.Hostname() != "login.microsoftonline.com" || r.URL.User != nil || (r.URL.Port() != "" && r.URL.Port() != "443") {
		return nil, ErrInvalidInput
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	response, err := t.base.RoundTrip(r.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("Microsoft identity endpoint unavailable")
	}
	defer response.Body.Close()
	const limit = 2 << 20
	var raw []byte
	if response.StatusCode == http.StatusTooManyRequests || response.StatusCode == http.StatusServiceUnavailable {
		// A complete token error can still signal revoked consent. Bound
		// the optional read so a stalled endpoint cannot eat the search
		// deadline, and never treat a partial token response as evidence.
		var complete bool
		raw, complete = httpresponse.ReadErrorBody(ctx, cancel, response, limit)
		if !complete {
			if len(raw) != 0 {
				response.Header.Del("Retry-After")
			}
			response.Body = http.NoBody
			response.ContentLength = 0
			return response, nil
		}
	} else {
		raw, err = io.ReadAll(io.LimitReader(response.Body, limit+1))
		if err != nil || len(raw) > limit {
			return nil, fmt.Errorf("Microsoft identity response exceeds limit")
		}
	}
	response.Body = io.NopCloser(bytes.NewReader(raw))
	return response, nil
}
func (c MicrosoftPublicClient) restrictedClient() *http.Client {
	client := http.Client{Timeout: 30 * time.Second}
	if c.HTTPClient != nil {
		client = *c.HTTPClient
	}
	if client.Timeout == 0 || client.Timeout > 30*time.Second {
		client.Timeout = 30 * time.Second
	}
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	client.Transport = microsoftPublicTransport{base}
	return &client
}

type MicrosoftIdentity struct{ TenantID, ObjectID string }

// VerifyIdentity treats tid as an untrusted routing hint within one fixed
// Microsoft origin. Only signed issuer/audience/member claims confer identity.
// A nonempty nonce is mandatory for browser code exchange; refresh/device token
// responses can omit nonce and remain bound to their TLS-protected grant.
func (c MicrosoftPublicClient) VerifyIdentity(ctx context.Context, raw, nonce, clientID string) (MicrosoftIdentity, error) {
	empty := MicrosoftIdentity{}
	if !microsoftCredentialGUID(clientID) || (nonce != "" && len(nonce) < 32) || len(raw) > 64<<10 {
		return empty, ErrInvalidInput
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return empty, ErrInvalidInput
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return empty, ErrInvalidInput
	}
	var hint struct {
		TenantID string `json:"tid"`
	}
	if json.Unmarshal(payload, &hint) != nil || !microsoftCredentialGUID(hint.TenantID) || hint.TenantID == "9188040d-6c67-4c5b-b112-36a304b66dad" {
		return empty, fmt.Errorf("Microsoft work or school member account required")
	}
	issuer := "https://login.microsoftonline.com/" + hint.TenantID + "/v2.0"
	ctx = oidc.ClientContext(ctx, c.restrictedClient())
	provider, err := oidc.NewProvider(ctx, issuer)
	if err != nil {
		return empty, fmt.Errorf("Microsoft identity metadata unavailable")
	}
	token, err := provider.Verifier(&oidc.Config{ClientID: clientID, SupportedSigningAlgs: []string{"RS256"}}).Verify(ctx, raw)
	if err != nil || token.Subject == "" || (nonce != "" && subtle.ConstantTimeCompare([]byte(token.Nonce), []byte(nonce)) != 1) {
		return empty, fmt.Errorf("Microsoft identity could not be verified")
	}
	var claims struct {
		TenantID string          `json:"tid"`
		ObjectID string          `json:"oid"`
		Account  json.RawMessage `json:"acct"`
	}
	if token.Claims(&claims) != nil || claims.TenantID != hint.TenantID || !microsoftCredentialGUID(claims.ObjectID) {
		return empty, ErrInvalidInput
	}
	if string(claims.Account) != "0" && string(claims.Account) != `"0"` {
		return empty, fmt.Errorf("Microsoft work or school member account required")
	}
	return MicrosoftIdentity{TenantID: claims.TenantID, ObjectID: claims.ObjectID}, nil
}
