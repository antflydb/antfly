package identity

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

func TestSCIMAndDeviceLifecycle(t *testing.T) {
	file := filepath.Join(t.TempDir(), "directory")
	secret := RandomID()
	dir, err := OpenDirectory(file, "one", secret)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dir.Close() }()
	call := func(method, path, body string, want int) Resource {
		t.Helper()
		r := httptest.NewRequest(method, "/scim/v2/"+path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+secret)
		w := httptest.NewRecorder()
		dir.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
		}
		var resource Resource
		if want == 201 || want == 200 {
			if err := json.Unmarshal(w.Body.Bytes(), &resource); err != nil {
				t.Fatal(err)
			}
		}
		return resource
	}
	user := call("POST", "Users", `{"externalId":"alice","userName":"A","region":"west"}`, 201)
	call("POST", "Users", `{"externalId":"alice","userName":"B"}`, 409)
	group := call("POST", "Groups", `{"externalId":"team","displayName":"Readers","members":[{"value":"`+user.ID+`"}]}`, 201)
	call("PATCH", "Groups/"+group.ID, `{"Operations":[{"op":"remove","path":"members"},{"op":"add","path":"members","value":[{"value":"missing"}]}]}`, 400)
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	if wrong, e := OpenDirectory(file, "two", secret); e == nil {
		wrong.Close()
		t.Fatal("provider substitution accepted")
	}
	dir, err = OpenDirectory(file, "one", secret)
	if err != nil {
		t.Fatal(err)
	}
	id, ok := dir.resolve("alice")
	if !ok || id.Subject != user.ID || id.Groups[0] != "team" || id.Attributes["attr_region"] != "west" {
		t.Fatal("membership lost")
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	s := Service{issuer: Issuer{URL: "https://id", Audience: "db", Key: key}, dir: dir, devices: map[string]*login{}}
	poll := func(code string, want int) string {
		t.Helper()
		r := httptest.NewRequest("POST", "/token", strings.NewReader(url.Values{"device_code": {code}, "client_id": {client}, "grant_type": {deviceGrant}}.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		s.token(w, r)
		if w.Code != want {
			t.Fatalf("token response %d", w.Code)
		}
		var result struct {
			Access string `json:"access_token"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result.Access
	}
	s.devices["test"] = &login{subject: "alice", expires: time.Now().Add(time.Minute)}
	raw := poll("test", 200)
	poll("test", 400)
	signed, err := jwt.ParseSigned(raw, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil {
		t.Fatal(err)
	}
	var claims jwt.Claims
	if err = signed.Claims(&key.PublicKey, &claims); err != nil || claims.Subject != user.ID || !claims.Audience.Contains("db") {
		t.Fatal("unexpected claims", err)
	}
	s.devices["pending"] = &login{subject: "alice", expires: time.Now().Add(time.Minute)}
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","path":"active","value":false}]}`, 200)
	poll("pending", 400)
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","value":{"userName":"renamed"}}]}`, 200)
	if _, ok := dir.resolve("alice"); ok {
		t.Fatal("profile patch reactivated user")
	}
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","path":"active","value":true}]}`, 200)
	if _, ok := dir.resolve("alice"); ok {
		t.Fatal("reactivation restored group")
	}
}

func TestIssueInteropFixture(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	iss := Issuer{URL: "https://id.example", Audience: "antfly", Key: key}
	id := Identity{Subject: "test-user", Groups: []string{"engineering"}, Attributes: map[string]string{"attr_region": "west"}}
	now := time.Unix(1700000000, 0)
	if os.Getenv("ANTFLY_TEST_LIVE") == "1" {
		now = time.Now()
	}
	token, err := iss.Issue(id, client, now)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{iss.PublicKey()}})
	if err != nil {
		t.Fatal(err)
	}
	// Only public verification material. Never write the ephemeral signing key.
	if path := os.Getenv("ANTFLY_TEST_FIXTURE_DIR"); path != "" {
		for name, b := range map[string][]byte{"oauth.jwks": keys, "oauth.jwt": []byte(token)} {
			if err := os.WriteFile(filepath.Join(path, name), b, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
}
