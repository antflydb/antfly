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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources/internal/httpresponse"
)

// MicrosoftCredential is secret keystore state, never profile/catalog data.
type MicrosoftCredential struct {
	Version         int       `json:"version"`
	Generation      int64     `json:"generation"`
	ClientID        string    `json:"client_id"`
	TenantID        string    `json:"tenant_id"`
	ObjectID        string    `json:"object_id"`
	AccessToken     string    `json:"access_token"`
	RefreshToken    string    `json:"refresh_token"`
	ExpiresAt       time.Time `json:"expires_at"`
	Scopes          []string  `json:"scopes"`
	RequestedScopes []string  `json:"requested_scopes"`
}

func (MicrosoftCredential) String() string   { return "Microsoft credential [redacted]" }
func (MicrosoftCredential) GoString() string { return "Microsoft credential [redacted]" }

// CompareAndSwap must atomically persist the entire credential before returning
// true. Expected -1 creates an absent entry at generation 0. Account and client
// replacement requires a new reference, never overwriting another identity.
type MicrosoftCredentialStore interface {
	Load(context.Context, string) (MicrosoftCredential, error)
	CompareAndSwap(context.Context, string, int64, MicrosoftCredential) (bool, error)
}

type MicrosoftPublicClient struct{ HTTPClient *http.Client }

// Lease renewal needs fresh scope evidence even while a bearer remains usable.
// Ordinary content reads keep the existing token cache.
type microsoftAuditRefreshKey struct{}

func microsoftAuditContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, microsoftAuditRefreshKey{}, true)
}

type microsoftPublicTokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	IDToken      string `json:"id_token"`
	TokenType    string `json:"token_type"`
	Scope        string `json:"scope"`
	ExpiresIn    int64  `json:"expires_in"`
	Error        string `json:"error"`
}

func microsoftCredentialGUID(s string) bool {
	return canonicalID(s) && s != "00000000-0000-0000-0000-000000000000"
}
func validMicrosoftCredential(c MicrosoftCredential) bool {
	return c.Version == 1 && c.Generation >= 0 && microsoftCredentialGUID(c.ClientID) && microsoftCredentialGUID(c.TenantID) && c.TenantID != "9188040d-6c67-4c5b-b112-36a304b66dad" && microsoftCredentialGUID(c.ObjectID) && c.RefreshToken != "" && len(c.RefreshToken) <= 64<<10 && len(c.AccessToken) <= 64<<10 && len(c.Scopes) <= 256 && len(c.RequestedScopes) <= 256 && (microsoftPublicReadable(c.RequestedScopes) || microsoftPublicReadable(c.Scopes))
}
func microsoftPublicScopes(raw string) ([]string, error) {
	if len(raw) > 16<<10 {
		return nil, ErrInvalidInput
	}
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, " ")
	if len(parts) > 256 {
		return nil, ErrInvalidInput
	}
	for i, scope := range parts {
		if len(scope) == 0 || len(scope) > 1024 {
			return nil, ErrInvalidInput
		}
		for _, r := range scope {
			if r < 0x21 || r > 0x7e || r == '"' || r == '\\' {
				return nil, ErrInvalidInput
			}
		}
		parts[i] = strings.TrimPrefix(scope, "https://graph.microsoft.com/")
	}
	slices.Sort(parts)
	return slices.Compact(parts), nil
}
func microsoftPublicReadable(scopes []string) bool {
	return slices.Contains(scopes, "Sites.Read.All") || slices.Contains(scopes, "Files.Read")
}

// NewMicrosoftCredentialConnector binds all later snapshots to the account and
// public client read at construction, including across refresh/reconnect races.
func NewMicrosoftCredentialConnector(ctx context.Context, ref string, store MicrosoftCredentialStore, client MicrosoftPublicClient) (*CollaborationConnector, error) {
	if store == nil || !microsoftCredentialGUID(ref) {
		return nil, fmt.Errorf("Microsoft credential reference required")
	}
	pinned, err := store.Load(ctx, ref)
	if err != nil || !validMicrosoftCredential(pinned) {
		return nil, fmt.Errorf("Microsoft credential unavailable; connect again")
	}
	connector := &CollaborationConnector{ProviderName: ProviderMicrosoft365, MicrosoftTenantID: pinned.TenantID, MicrosoftObjectID: pinned.ObjectID}
	connector.AccessTokenSnapshot = func(ctx context.Context) (TokenSnapshot, error) {
		forceRefresh, _ := ctx.Value(microsoftAuditRefreshKey{}).(bool)
		initialGeneration := int64(-1)
		for attempt := 0; attempt < 3; attempt++ {
			current, err := store.Load(ctx, ref)
			if err != nil || !validMicrosoftCredential(current) {
				return TokenSnapshot{}, fmt.Errorf("Microsoft credential unavailable; connect again")
			}
			if current.ClientID != pinned.ClientID || current.TenantID != pinned.TenantID || current.ObjectID != pinned.ObjectID {
				return TokenSnapshot{}, fmt.Errorf("Microsoft credential identity changed")
			}
			if initialGeneration < 0 {
				initialGeneration = current.Generation
			}
			if (!forceRefresh || current.Generation > initialGeneration) && current.ExpiresAt.After(time.Now().Add(time.Minute)) && current.AccessToken != "" && microsoftPublicReadable(current.Scopes) {
				return TokenSnapshot{Bearer: current.AccessToken, Expiry: current.ExpiresAt, GrantedScopes: append([]string(nil), current.Scopes...), TenantID: current.TenantID, ObjectID: current.ObjectID, CredentialGeneration: current.Generation}, nil
			}
			requested := current.RequestedScopes
			if len(requested) == 0 {
				requested = current.Scopes
			}
			readScope := "Files.Read"
			if slices.Contains(requested, "Sites.Read.All") {
				readScope = "Sites.Read.All"
			}
			requested = []string{readScope}
			result, err := client.token(ctx, current.TenantID, url.Values{"grant_type": {"refresh_token"}, "client_id": {current.ClientID}, "refresh_token": {current.RefreshToken}, "scope": {"openid profile offline_access " + readScope}})
			if err != nil {
				// A concurrent reconnect or refresh may have rotated the grant
				// while the token request was in flight. Revalidate its winner.
				if microsoftConfirmedDenial(err) {
					if latest, loadErr := store.Load(ctx, ref); loadErr == nil && latest.Generation > current.Generation {
						continue
					}
				}
				return TokenSnapshot{}, err
			}
			if result.IDToken != "" {
				identity, err := client.VerifyIdentity(ctx, result.IDToken, "", current.ClientID)
				if err != nil || identity.TenantID != current.TenantID || identity.ObjectID != current.ObjectID {
					return TokenSnapshot{}, fmt.Errorf("Microsoft refresh identity could not be verified")
				}
			}
			next := current
			next.RequestedScopes = append([]string(nil), requested...)
			next.Generation++
			next.AccessToken = result.AccessToken
			next.ExpiresAt = time.Now().Add(time.Duration(result.ExpiresIn) * time.Second)
			if result.RefreshToken != "" {
				next.RefreshToken = result.RefreshToken
			}
			next.Scopes, err = microsoftPublicScopes(result.Scope)
			if err != nil {
				return TokenSnapshot{}, fmt.Errorf("Microsoft returned invalid scope evidence")
			}
			// Persist a rotated refresh token even if usable scope evidence is
			// absent. Never fall back to the old bearer/scope after this response.
			committed, err := store.CompareAndSwap(ctx, ref, current.Generation, next)
			if err != nil {
				return TokenSnapshot{}, fmt.Errorf("Microsoft refresh could not be saved")
			}
			if !committed {
				continue
			}
			if !microsoftPublicReadable(next.Scopes) {
				return TokenSnapshot{}, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 403, Code: "insufficient_scope"}
			}
			return TokenSnapshot{Bearer: next.AccessToken, Expiry: next.ExpiresAt, GrantedScopes: append([]string(nil), next.Scopes...), TenantID: next.TenantID, ObjectID: next.ObjectID, CredentialGeneration: next.Generation}, nil
		}
		return TokenSnapshot{}, fmt.Errorf("Microsoft credential changed during refresh; retry")
	}
	return connector, nil
}

func (c MicrosoftPublicClient) token(ctx context.Context, tenant string, form url.Values) (microsoftPublicTokenResponse, error) {
	var result microsoftPublicTokenResponse
	if tenant != "organizations" && !microsoftCredentialGUID(tenant) {
		return result, ErrInvalidInput
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://login.microsoftonline.com/"+tenant+"/oauth2/v2.0/token", strings.NewReader(form.Encode()))
	if err != nil {
		return result, ErrInvalidInput
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := c.restrictedClient().Do(request)
	if err != nil {
		return result, fmt.Errorf("Microsoft token endpoint unavailable")
	}
	defer response.Body.Close()
	decoder := json.NewDecoder(response.Body)
	decodeFailed := decoder.Decode(&result) != nil || decoder.Decode(new(any)) != io.EOF
	if response.StatusCode == http.StatusOK && decodeFailed {
		return microsoftPublicTokenResponse{}, fmt.Errorf("Microsoft returned an invalid token response")
	}
	if response.StatusCode != http.StatusOK || result.Error != "" {
		code, status := "authorization_failed", response.StatusCode
		switch result.Error {
		case "invalid_grant", "interaction_required", "login_required":
			code, status = "reconnect_required", 401
		case "invalid_client", "unauthorized_client":
			code, status = "public_client_not_configured", 403
		case "access_denied", "authorization_declined":
			code, status = "policy_or_consent_blocked", 403
		}
		if status < 400 || status > 599 {
			status = 502
		}
		failure := &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: status, Code: code}
		if status == http.StatusTooManyRequests {
			failure.Code = "throttled"
		}
		if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
			// Forward only a provider deadline. Audit fallback waits belong
			// to AuthorizeInventory and must not reach a viewer response.
			failure.RetryAt = httpresponse.RetryAt(response.Header.Values("Retry-After"), time.Now())
		}
		return result, failure
	}
	if !strings.EqualFold(result.TokenType, "Bearer") || result.AccessToken == "" || len(result.AccessToken) > 64<<10 || len(result.RefreshToken) > 64<<10 || result.ExpiresIn < 1 || result.ExpiresIn > 86400 {
		return microsoftPublicTokenResponse{}, fmt.Errorf("Microsoft returned an invalid token response")
	}
	return result, nil
}
