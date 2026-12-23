package identity

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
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
	service, err := New(ctx, Config{Issuer: "https://service.example", Audience: "db", DirectoryFile: filepath.Join(t.TempDir(), "state"), ClientID: "client", OIDCIssuer: idp.URL}, Issuer{Key: key}, RandomID(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	active := true
	service.dir.(*Directory).data.Users["alice"] = Resource{ID: "alice", External: "idp-sub", Active: &active}
	service.dir.(*Directory).data.Groups["dev"] = Resource{External: "dev", Members: []Member{{Value: "alice"}}}
	post := func(path string, values url.Values, expected int) *http.Response {
		t.Helper()
		r := httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(values.Encode()))
		r.Header.Set("Origin", service.url)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		service.ServeHTTP(w, r)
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
		signed, err := jwt.Signed(signer).Claims(map[string]any{"iss": idp.URL, "aud": "client", "sub": "idp-sub", "iat": now.Unix(), "exp": now.Add(time.Minute).Unix(), "nonce": fields.Get("nonce")}).Serialize()
		if err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		send(w, 200, map[string]string{"id_token": signed, "access_token": "opaque", "token_type": "Bearer"})
	})
	callback := httptest.NewRequestWithContext(ctx, "GET", "/callback?code=abc&state="+fields.Get("state"), nil)
	callback.AddCookie(redirect.Cookies()[0])
	for _, want := range []int{200, 400} {
		w := httptest.NewRecorder()
		service.ServeHTTP(w, callback)
		if w.Code != want {
			t.Fatalf("callback want %d, got %d: %s", want, w.Code, w.Body)
		}
	}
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
	delete(service.dir.(*Directory).data.Groups, "dev")
	refresh(second, 400)
	service.dir.(*Directory).data.Groups["dev"] = Resource{External: "dev", Members: []Member{{Value: "alice"}}}
	refresh(second, 400)
	post("/revoke", url.Values{"client_id": {client}, "token": {second}}, 200)
}
