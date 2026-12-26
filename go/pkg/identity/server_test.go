package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/oauth2"
)

// Two service instances share one test store. Its files have a single owner
// and each logical client releases only its own handle.
type testStorageHandle struct{ Storage }

func (testStorageHandle) Close() error { return nil }

func TestBrowserDeviceLogin(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	idp := httptest.NewTLSServer(mux)
	defer idp.Close()
	ctx := oidc.ClientContext(t.Context(), idp.Client())
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		send(w, 200, map[string]any{"issuer": idp.URL, "authorization_endpoint": idp.URL + "/login", "token_endpoint": idp.URL + "/token", "jwks_uri": idp.URL + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"}})
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, r *http.Request) {
		send(w, 200, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey}}})
	})
	cfg := Config{Issuer: "https://service.example", Audience: "db", ClientID: "client", OIDCIssuer: idp.URL}
	cfg.Assignments = Assignments{GroupClaim: "groups", SSO: map[string]string{"on-call": "operator"}}
	scope := StorageScope{Issuer: cfg.Issuer, Audience: cfg.Audience, ClientID: cfg.ClientID, Realm: "oidc:" + idp.URL}
	path, secret := filepath.Join(t.TempDir(), "state"), RandomID()
	store, err := OpenFileStorage(scope, path, path+".grants", secret)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	adapters := Adapters{Tokens: Issuer{URL: cfg.Issuer, Audience: cfg.Audience, Key: key}, OpenStorage: func(_ context.Context, got StorageScope) (Storage, error) {
		if got != scope {
			t.Fatalf("wrong storage scope: %+v", got)
		}
		return testStorageHandle{store}, nil
	}}
	t.Run("never fall back to private state", func(t *testing.T) {
		unavailable := adapters
		unavailable.OpenStorage = func(context.Context, StorageScope) (Storage, error) { return nil, ErrUnavailable }
		if _, err := NewWithAdapters(ctx, cfg, unavailable, secret, "test"); !errors.Is(err, ErrUnavailable) {
			t.Fatal("backend error was lost", err)
		}
		invalid := cfg
		invalid.GrantFile = filepath.Join(t.TempDir(), "grants")
		if _, err := NewWithAdapters(ctx, invalid, adapters, secret, "test"); err == nil {
			t.Fatal("mixed shared and file stores")
		}
		mixed := adapters
		mixed.Sessions = &memorySessions{}
		if _, err := NewWithAdapters(ctx, cfg, mixed, secret, "test"); err == nil {
			t.Fatal("mixed shared and private sessions")
		}
	})
	replica := func() *Service {
		svc, err := NewWithAdapters(ctx, cfg, adapters, secret, "test")
		if err != nil {
			t.Fatal(err)
		}
		return svc
	}
	service, peer := replica(), replica()
	defer service.Close()
	defer peer.Close()
	if service.providerHTTP == nil || service.providerHTTP.Timeout <= 0 || idp.Client().Timeout != 0 {
		t.Fatal("expected a bounded provider client without changing the caller's timeout")
	}
	scim := func(svc *Service, method, path, body string, status int) Resource {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, "/scim/v2/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+secret)
		w := httptest.NewRecorder()
		svc.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("SCIM %s: %d", path, w.Code)
		}
		var resource Resource
		if status != 204 && json.Unmarshal(w.Body.Bytes(), &resource) != nil {
			t.Fatal("invalid resource")
		}
		return resource
	}
	user := scim(service, "POST", "Users", `{"externalId":"idp-sub","userName":"alice"}`, 201)
	groupBody := fmt.Sprintf(`{"externalId":"dev","displayName":"dev","members":[{"value":%q}]}`, user.ID)
	group := scim(peer, "POST", "Groups", groupBody, 201)
	next := service
	post := func(path string, values url.Values, expected int) *http.Response {
		t.Helper()
		r := httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(values.Encode()))
		r.Header.Set("Origin", service.url)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		next.ServeHTTP(w, r)
		if next == service {
			next = peer
		} else {
			next = service
		}
		if w.Code != expected {
			t.Fatalf("%s returned %d", path, w.Code)
		}
		return w.Result()
	}
	var device struct {
		Code     string `json:"device_code"`
		UserCode string `json:"user_code"`
	}
	start := post("/device", url.Values{"client_id": {client}, "scope": {"offline_access"}}, 200)
	if err := json.NewDecoder(start.Body).Decode(&device); err != nil {
		t.Fatal(err)
	}
	redirect := post("/activate", url.Values{"code": {device.UserCode}}, 303)
	location, err := redirect.Location()
	if err != nil {
		t.Fatal(err)
	}
	fields := location.Query()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		if oauth2.S256ChallengeFromVerifier(r.PostFormValue("code_verifier")) != fields.Get("code_challenge") {
			t.Error("PKCE mismatch")
		}
		now := time.Now()
		signed, err := jwt.Signed(signer).Claims(map[string]any{"iss": idp.URL, "aud": "client", "sub": "idp-sub", "iat": now.Unix(), "exp": now.Add(time.Minute).Unix(), "nonce": fields.Get("nonce"), "groups": []string{strings.Repeat("x", 50000), "on-call", "on-call"}}).Serialize()
		if err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		send(w, 200, map[string]string{"id_token": signed, "access_token": "opaque", "token_type": "Bearer"})
	})
	// Browser requests do not inherit the discovery context or its TLS client.
	callback := httptest.NewRequestWithContext(t.Context(), "GET", "/callback?code=abc&state="+fields.Get("state"), nil)
	callback.AddCookie(redirect.Cookies()[0])
	for _, want := range []int{200, 400} {
		w := httptest.NewRecorder()
		next.ServeHTTP(w, callback)
		if next == service {
			next = peer
		} else {
			next = service
		}
		if w.Code != want {
			t.Fatalf("callback want %d, got %d: %s", want, w.Code, w.Body)
		}
	}
	// Unmapped group claims must not consume the 64 KiB sealed record
	// budget. Retain each configured upstream value once for re-resolution.
	if err := store.sessions.Update(t.Context(), func(devices map[string]*Device) {
		approved := devices[digest(device.Code)]
		if approved == nil || len(approved.SSO) != 1 || approved.SSO[0] != "on-call" {
			t.Fatal("expected only the mapped SSO group in the device record")
		}
	}); err != nil {
		t.Fatal(err)
	}
	next = peer
	login := post("/token", url.Values{"client_id": {client}, "grant_type": {deviceGrant}, "device_code": {device.Code}}, 200)
	readRefresh := func(resp *http.Response) string {
		var reply map[string]any
		if json.NewDecoder(resp.Body).Decode(&reply) != nil || reply["refresh_token"] == nil {
			t.Fatal("missing refresh token")
		}
		return reply["refresh_token"].(string)
	}
	first := readRefresh(login)
	refresh := func(value string, status int) *http.Response {
		return post("/token", url.Values{"client_id": {client}, "grant_type": {"refresh_token"}, "refresh_token": {value}}, status)
	}
	second := readRefresh(refresh(first, 200))
	if first == second {
		t.Fatal("refresh token did not rotate")
	}
	scim(peer, "DELETE", "Groups/"+group.ID, "", 204)
	refresh(second, 400)
	scim(service, "POST", "Groups", groupBody, 201)
	refresh(second, 400)
	post("/revoke", url.Values{"client_id": {client}, "token": {second}}, 200)
}
