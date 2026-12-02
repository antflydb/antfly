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
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// This registration still requires publisher verification and native-client
// configuration before live standalone qualification. A caller may use its own
// Entra public client with the required desktop redirect and optional acct claim.
const DefaultMicrosoftSourceClientID = "089ab01e-9cbd-4ba9-b9bc-b646ffd98d59"

var ErrMicrosoftBrowserUnavailable = errors.New("Microsoft browser sign-in unavailable; use device-code sign-in")

func microsoftAuthorizationScope(service string) (string, error) {
	switch service {
	case "", "sharepoint":
		return "Sites.Read.All", nil
	case "onedrive":
		return "Files.Read", nil
	}
	return "", fmt.Errorf("Microsoft service must be sharepoint or onedrive")
}
func microsoftRandomVerifier() (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// AuthorizeBrowser returns verified secret state; callers must persist it before
// reporting a connection as saved. open receives only a Microsoft authorization
// URL and must return promptly. No listener binds to a non-loopback interface.
func (c MicrosoftPublicClient) AuthorizeBrowser(ctx context.Context, clientID, service string, open func(string) error) (MicrosoftCredential, error) {
	empty := MicrosoftCredential{}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if clientID == "" {
		clientID = DefaultMicrosoftSourceClientID
	}
	scope, err := microsoftAuthorizationScope(service)
	if err != nil {
		return empty, err
	}
	if !microsoftCredentialGUID(clientID) || open == nil {
		return empty, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return empty, ErrMicrosoftBrowserUnavailable
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	// Entra documents ephemeral-port equivalence for localhost redirects.
	redirect := fmt.Sprintf("http://localhost:%d/microsoft/callback", port)
	expectedHost := fmt.Sprintf("localhost:%d", port)
	state, err := microsoftRandomVerifier()
	if err != nil {
		return empty, err
	}
	nonce, err := microsoftRandomVerifier()
	if err != nil {
		return empty, err
	}
	verifier, err := microsoftRandomVerifier()
	if err != nil {
		return empty, err
	}
	challenge := sha256.Sum256([]byte(verifier))
	parameters := url.Values{"client_id": {clientID}, "response_type": {"code"}, "response_mode": {"query"}, "redirect_uri": {redirect}, "scope": {"openid profile offline_access " + scope}, "state": {state}, "nonce": {nonce}, "code_challenge": {base64.RawURLEncoding.EncodeToString(challenge[:])}, "code_challenge_method": {"S256"}, "prompt": {"select_account"}}
	type callback struct {
		code string
		err  error
	}
	returned := make(chan callback, 1)
	var consumed atomic.Bool
	server := &http.Server{ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		remote, _, _ := net.SplitHostPort(r.RemoteAddr)
		if r.Method != http.MethodGet || r.URL.Path != "/microsoft/callback" || r.Host != expectedHost || remote != "127.0.0.1" || len(r.URL.RawQuery) > 16<<10 {
			http.Error(w, "Invalid sign-in response.", 400)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["state"]) != 1 || subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(state)) != 1 {
			http.Error(w, "Invalid sign-in state.", 400)
			return
		}
		code, denied := query.Get("code"), query.Get("error")
		if len(query["code"]) > 1 || len(query["error"]) > 1 || (code != "") == (denied != "") || len(code) > 8192 || len(denied) > 256 {
			http.Error(w, "Invalid sign-in response.", 400)
			return
		}
		if !consumed.CompareAndSwap(false, true) {
			http.Error(w, "Sign-in response already received.", 409)
			return
		}
		result := callback{code: code}
		if denied != "" {
			result.err = fmt.Errorf("Microsoft sign-in did not grant access; check administrator consent or try again")
		}
		returned <- result
		fmt.Fprintln(w, "Microsoft returned. Return to your terminal to finish connecting.")
	})}
	defer server.Close()
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- server.Serve(listener) }()
	if err := open("https://login.microsoftonline.com/organizations/oauth2/v2.0/authorize?" + parameters.Encode()); err != nil {
		return empty, ErrMicrosoftBrowserUnavailable
	}
	var code string
	select {
	case <-ctx.Done():
		return empty, ctx.Err()
	case <-serveErrors:
		return empty, ErrMicrosoftBrowserUnavailable
	case result := <-returned:
		if result.err != nil {
			return empty, result.err
		}
		code = result.code
	}
	result, err := c.token(ctx, "organizations", url.Values{"grant_type": {"authorization_code"}, "client_id": {clientID}, "code": {code}, "redirect_uri": {redirect}, "code_verifier": {verifier}})
	if err != nil {
		return empty, err
	}
	return c.authorizedCredential(ctx, result, clientID, scope, nonce)
}

func (c MicrosoftPublicClient) authorizedCredential(ctx context.Context, result microsoftPublicTokenResponse, clientID, scope, nonce string) (MicrosoftCredential, error) {
	if result.RefreshToken == "" || result.IDToken == "" {
		return MicrosoftCredential{}, fmt.Errorf("Microsoft did not return offline identity credentials")
	}
	identity, err := c.VerifyIdentity(ctx, result.IDToken, nonce, clientID)
	if err != nil {
		return MicrosoftCredential{}, err
	}
	scopes, err := microsoftPublicScopes(result.Scope)
	if err != nil || !slices.Contains(scopes, scope) {
		return MicrosoftCredential{}, fmt.Errorf("Microsoft did not grant the requested read scope; check administrator consent")
	}
	return MicrosoftCredential{Version: 1, Generation: 0, ClientID: clientID, TenantID: identity.TenantID, ObjectID: identity.ObjectID, AccessToken: result.AccessToken, RefreshToken: result.RefreshToken, ExpiresAt: time.Now().Add(time.Duration(result.ExpiresIn) * time.Second), Scopes: scopes, RequestedScopes: []string{scope}}, nil
}

// SaveMicrosoftCredential creates a new opaque reference or reconnects the same
// pinned account. Persistence failure never returns a usable connection reference.
func SaveMicrosoftCredential(ctx context.Context, store MicrosoftCredentialStore, ref string, credential MicrosoftCredential) (string, error) {
	if store == nil || !validMicrosoftCredential(credential) {
		return "", ErrInvalidInput
	}
	if ref == "" {
		ref = uuid.NewString()
		credential.Generation = 0
		ok, err := store.CompareAndSwap(ctx, ref, -1, credential)
		if err != nil || !ok {
			return "", fmt.Errorf("Microsoft credential could not be saved in the OS keystore")
		}
		return ref, nil
	}
	if !microsoftCredentialGUID(ref) {
		return "", ErrInvalidInput
	}
	for attempt := 0; attempt < 3; attempt++ {
		current, err := store.Load(ctx, ref)
		if err != nil {
			return "", fmt.Errorf("Microsoft reconnect credential unavailable")
		}
		if current.ClientID != credential.ClientID || current.TenantID != credential.TenantID || current.ObjectID != credential.ObjectID {
			return "", fmt.Errorf("Microsoft reconnect account differs; create a new connection")
		}
		credential.Generation = current.Generation + 1
		ok, err := store.CompareAndSwap(ctx, ref, current.Generation, credential)
		if err != nil {
			return "", fmt.Errorf("Microsoft reconnect credential could not be saved")
		}
		if ok {
			return ref, nil
		}
	}
	return "", fmt.Errorf("Microsoft reconnect changed during save; retry")
}
