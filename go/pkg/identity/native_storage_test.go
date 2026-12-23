package identity

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNativeCredentialReplicas(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	rev := 0
	sealed := ""
	token := RandomID()
	directory := digest(RandomID())[:32]
	failed := false
	// The fake implements only the sealed CAS endpoint. Directory and JWT
	// interop use a real server in the native runtime tests.
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/identity/v1/directories/"+directory+"/credentials" || r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(401)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case "GET":
			send(w, 200, map[string]string{"revision": strconv.Itoa(rev), "sealed": sealed})
		case "PUT":
			var in struct {
				Expected string `json:"expected_revision"`
				Sealed   string
			}
			if json.NewDecoder(r.Body).Decode(&in) != nil {
				w.WriteHeader(400)
				return
			}
			if in.Expected != strconv.Itoa(rev) {
				w.WriteHeader(409)
				return
			}
			rev++
			sealed = in.Sealed
			if failed {
				w.WriteHeader(503)
				return
			}
			send(w, 200, map[string]string{"revision": strconv.Itoa(rev)})
		default:
			w.WriteHeader(405)
		}
	}))
	defer api.Close()
	cfg := NativeConfig{Origin: api.URL, Directory: directory, ServiceToken: token, EncryptionKey: digest(RandomID())}
	scope := StorageScope{Issuer: "https://id.example", Audience: "db", Realm: "saml:test"}
	open := func() *nativeStore {
		s, err := cfg.open(ctx, scope, api.Client().Transport)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first, second := open(), open()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	key, code := digest(RandomID()), digest(RandomID())
	challenge := BrowserChallenge{Nonce: RandomID(), PKCE: RandomID(), Browser: RandomID()}
	check(first.CreateDevice(ctx, key, code, true, time.Now().Add(time.Minute)))
	check(second.BindBrowser(ctx, code, challenge))
	mu.Lock()
	if strings.Contains(sealed, challenge.PKCE) {
		t.Error("unsealed challenge")
	}
	mu.Unlock()
	_, d, err := open().ClaimBrowser(ctx, challenge.Browser)
	check(err)
	if d.PKCE != challenge.PKCE {
		t.Fatal("lost browser challenge")
	}
	d.Subject, d.UserID, d.Version = "subject", "user", 4
	check(first.ApproveDevice(ctx, key, d))
	initial := digest(RandomID())
	if _, err := second.RedeemDevice(ctx, key, initial, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := first.RedeemDevice(ctx, key, digest(RandomID()), time.Now()); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("second redemption", err)
	}
	successors := []string{digest(RandomID()), digest(RandomID())}
	var results [2]error
	var wg sync.WaitGroup
	for i, s := range []*nativeStore{first, second} {
		wg.Go(func() { _, results[i] = s.RotateRefresh(ctx, initial, successors[i], time.Now()) })
	}
	wg.Wait()
	if !((results[0] == nil && errors.Is(results[1], ErrReplay)) || (results[1] == nil && errors.Is(results[0], ErrReplay))) {
		t.Fatal(results)
	}
	for _, next := range successors {
		if _, err := open().RotateRefresh(ctx, next, digest(RandomID()), time.Now()); !errors.Is(err, ErrInvalidGrant) {
			t.Fatal("family survived replay", err)
		}
	}
	assertion := digest(RandomID())
	mu.Lock()
	failed = true
	mu.Unlock()
	if err := first.ConsumeAssertion(ctx, assertion, time.Now().Add(time.Minute)); !errors.Is(err, ErrUnavailable) {
		t.Fatal("uncertain write", err)
	}
	mu.Lock()
	failed = false
	mu.Unlock()
	if err := second.ConsumeAssertion(ctx, assertion, time.Now().Add(time.Minute)); !errors.Is(err, ErrReplay) {
		t.Fatal("assertion replay", err)
	}
	other := scope
	other.Audience = "other"
	if _, err := cfg.open(ctx, other, api.Client().Transport); !errors.Is(err, ErrUnavailable) {
		t.Fatal("scope mismatch", err)
	}
	mu.Lock()
	rev++
	mu.Unlock()
	if _, err := cfg.open(ctx, scope, api.Client().Transport); !errors.Is(err, ErrUnavailable) {
		t.Fatal("wrong revision", err)
	}
}

func TestNativeStorageConfiguration(t *testing.T) {
	cfg := NativeConfig{Origin: "https://db.example", Directory: digest(RandomID())[:32], ServiceToken: RandomID(), EncryptionKey: digest(RandomID())}
	raw, err := json.Marshal(cfg)
	if err != nil || strings.Contains(string(raw), cfg.ServiceToken) || strings.Contains(string(raw), cfg.EncryptionKey) {
		t.Fatal("native secrets serialized")
	}
	scope := StorageScope{Issuer: "https://issuer.example", Audience: "db", Realm: "saml:org"}
	for _, origin := range []string{"http://db.example", "https://db.example/api", "https://user@db.example", "https://db.example?query"} {
		invalid := cfg
		invalid.Origin = origin
		if _, err := invalid.Open(t.Context(), scope); !errors.Is(err, ErrInvalid) {
			t.Errorf("accepted invalid origin %s", origin)
		}
	}
}
