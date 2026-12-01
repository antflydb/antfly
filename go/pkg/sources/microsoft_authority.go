// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

package sources

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// TokenSnapshot is one coherent credential generation. The credential owner
// validates interactive OIDC identity and maintains granted-scope evidence.
// Acquisition pins a snapshot for each authority operation; it never derives
// identity by decoding an unverified bearer or refresh-response ID token.
// Bearer tokens must never be persisted with source configuration or state.
type TokenSnapshot struct {
	Bearer               string `json:"-"`
	Expiry               time.Time
	GrantedScopes        []string
	TenantID             string
	ObjectID             string
	CredentialGeneration int64
}

func (c *CollaborationConnector) microsoftSnapshot(ctx context.Context, sharePoint bool) (TokenSnapshot, error) {
	if c.AccessTokenSnapshot == nil || c.MicrosoftTenantID == "" || c.MicrosoftObjectID == "" {
		return TokenSnapshot{}, fmt.Errorf("Microsoft authority evidence required")
	}
	snapshot, err := c.AccessTokenSnapshot(ctx)
	if err != nil {
		// Preserve typed authority and retry semantics without copying provider prose,
		// URLs, tokens, or unchecked error codes into acquisition diagnostics.
		var providerError *ProviderHTTPError
		if errors.As(err, &providerError) && providerError != nil {
			switch providerError.Status {
			case 401, 403, 429, 500, 502, 503, 504:
				return TokenSnapshot{}, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: providerError.Status, Code: "authority_unavailable", RetryAt: providerError.RetryAt}
			}
		}
		return TokenSnapshot{}, fmt.Errorf("Microsoft authority evidence unavailable")
	}
	if snapshot.Bearer == "" || !snapshot.Expiry.After(time.Now()) || snapshot.CredentialGeneration < 0 || snapshot.TenantID != c.MicrosoftTenantID || snapshot.ObjectID != c.MicrosoftObjectID {
		return TokenSnapshot{}, fmt.Errorf("Microsoft authority evidence invalid")
	}
	if len(snapshot.GrantedScopes) == 0 || len(snapshot.GrantedScopes) > 256 {
		return TokenSnapshot{}, fmt.Errorf("Microsoft scope evidence invalid")
	}
	allowed := false
	for _, scope := range snapshot.GrantedScopes {
		if len(scope) == 0 || len(scope) > 1024 {
			return TokenSnapshot{}, fmt.Errorf("Microsoft scope evidence invalid")
		}
		for _, r := range scope {
			if r < 0x21 || r > 0x7e || r == '"' || r == '\\' {
				return TokenSnapshot{}, fmt.Errorf("Microsoft scope evidence invalid")
			}
		}

		// Microsoft responses may qualify delegated scopes by the Graph resource.
		scope = strings.TrimPrefix(scope, "https://graph.microsoft.com/")
		if scope == "Sites.Read.All" || (!sharePoint && scope == "Files.Read") {
			allowed = true
		}
	}
	if !allowed {
		return TokenSnapshot{}, &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 403, Code: "insufficient_scope"}
	}
	snapshot.GrantedScopes = append([]string(nil), snapshot.GrantedScopes...)
	return snapshot, nil
}
