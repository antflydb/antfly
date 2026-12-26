package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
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
	if got := call("GET", "Groups/"+group.ID+"?excludedAttributes=members", "", 200); len(got.Members) > 0 {
		t.Fatal("members not excluded")
	}
	for _, tc := range []struct {
		path string
		size int
	}{{"Groups?excludedAttributes=Members", 0}, {"Groups", 1}} {
		req := httptest.NewRequest("GET", "/scim/v2/"+tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+secret)
		res := httptest.NewRecorder()
		dir.ServeHTTP(res, req)
		var list struct {
			Resources                  []Resource
			TotalResults, ItemsPerPage int
		}
		if res.Code != 200 || json.Unmarshal(res.Body.Bytes(), &list) != nil || list.TotalResults != 1 || list.ItemsPerPage != 1 || len(list.Resources) != 1 || len(list.Resources[0].Members) != tc.size {
			t.Fatal(tc.path, res.Code, res.Body)
		}
	}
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
	id, _, ok := dir.Lookup(t.Context(), "alice")
	if !ok || id.Subject != user.ID || id.Groups[0] != "team" || id.Attributes["attr_region"] != "west" {
		t.Fatal("membership lost")
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	local := &localCredentials{sessions: &memorySessions{items: map[string]*Device{}}}
	s := Service{issuer: Issuer{URL: "https://id", Audience: "db", Key: key}, dir: dir, credentials: local, audit: dir.audit}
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
	local.sessions.(*memorySessions).items[digest("test")] = &Device{UserID: user.ID, Subject: "alice", Expires: time.Now().Add(time.Minute)}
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
	local.sessions.(*memorySessions).items[digest("pending")] = &Device{UserID: user.ID, Subject: "alice", Expires: time.Now().Add(time.Minute)}
	store, err := openGrants(file+".grants", "one")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	local.grantStore = store
	refresh := RandomID()
	err = store.issue(*local.sessions.(*memorySessions).items[digest("pending")], digest(refresh), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","path":"active","value":false}]}`, 200)
	poll("pending", 400)
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","value":{"userName":"renamed"}}]}`, 200)
	if _, _, ok := s.resolve(t.Context(), Device{Subject: "alice"}); ok {
		t.Fatal("profile patch reactivated user")
	}
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","path":"active","value":true}]}`, 200)
	if _, _, ok := s.resolve(t.Context(), Device{Subject: "alice"}); ok {
		t.Fatal("reactivation restored group")
	}
	call("POST", "Groups", `{"externalId":"manual:operator","displayName":"Reserved"}`, 400)
	s.assignments = Assignments{Manual: map[string][]string{user.ID: {"operator"}}, GroupClaim: "groups", SSO: map[string]string{"approved": "reader"}}
	// Even an independent manual assignment on the reactivated user must
	// not restore a login from before deprovisioning.
	form := url.Values{"client_id": {client}, "grant_type": {"refresh_token"}, "refresh_token": {refresh}}
	req := httptest.NewRequest("POST", "/token", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response := httptest.NewRecorder()
	s.token(response, req)
	if response.Code != 400 || !strings.Contains(response.Body.String(), "invalid_grant") {
		t.Fatal("reactivation restored a revoked login")
	}
	login := Device{Subject: "alice", SSO: []string{"approved", "ignored", "approved"}}
	check := func(want ...string) {
		t.Helper()
		who, _, ok := s.resolve(t.Context(), login)
		if !ok || !slices.Equal(who.Groups, want) {
			t.Fatalf("unexpected groups %q", who.Groups)
		}
	}
	check("manual:operator", "sso:reader")
	call("PATCH", "Groups/"+group.ID, `{"Operations":[{"op":"add","path":"members","value":[{"value":"`+user.ID+`"}]}]}`, 200)
	check("manual:operator", "sso:reader", "team")
	call("PATCH", "Groups/"+group.ID, `{"Operations":[{"op":"remove","path":"members[value eq \"`+user.ID+`\"]"}]}`, 200)
	check("manual:operator", "sso:reader")
	_, version, _ := s.resolve(t.Context(), login)
	login.UserID, login.Version = user.ID, version
	call("DELETE", "Users/"+user.ID, "", 204)
	if _, _, ok := s.resolve(t.Context(), login); ok {
		t.Fatal("inactive user kept external assignments")
	}
	call("PATCH", "Users/"+user.ID, `{"Operations":[{"op":"replace","path":"active","value":true}]}`, 200)
	if _, _, ok := s.resolve(t.Context(), login); ok {
		t.Fatal("old device grant survived deactivation")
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

type managedLookup struct{ user Identity }

func (m managedLookup) Lookup(context.Context, string) (Identity, uint64, bool) {
	return m.user, 1, true
}

func TestManagedTokenDoesNotCarryCatalogMembership(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	issuer := Issuer{URL: "https://issuer.example", Audience: "db", Key: key}
	user := Identity{Directory: strings.Repeat("b", 32), Subject: strings.Repeat("a", 32), AuthorizationRevision: "41", CredentialGeneration: "1"}
	for range 1000 {
		user.Groups = append(user.Groups, RandomID())
		user.Roles = append(user.Roles, RandomID()[:32])
	}
	s := Service{dir: managedLookup{user}}
	for _, contributions := range []bool{false, true} {
		want := []string{}
		if contributions {
			s.assignments = Assignments{Manual: map[string][]string{user.Subject: {"direct"}}, SSO: map[string]string{"staff": "engineer"}}
			want = []string{"manual:direct", "sso:engineer"}
		}
		resolved, _, ok := s.resolve(t.Context(), Device{Subject: "upstream", SSO: []string{"staff"}})
		if !ok || !slices.Equal(resolved.Groups, want) {
			t.Fatal("unexpected managed contribution set")
		}
		raw, err := issuer.Issue(resolved, client, time.Now())
		if err != nil || len(raw) > 1400 {
			t.Fatalf("oversize managed token %d: %v", len(raw), err)
		}
		token, err := jwt.ParseSigned(raw, []jose.SignatureAlgorithm{jose.RS256})
		if err != nil {
			t.Fatal(err)
		}
		var claims struct {
			Groups   []string `json:"groups"`
			Revision string   `json:"antfly_revision"`
		}
		if err := token.Claims(&key.PublicKey, &claims); err != nil || claims.Groups == nil || !slices.Equal(claims.Groups, want) || claims.Revision != "41" {
			t.Fatal("invalid claims", err)
		}
	}
}
