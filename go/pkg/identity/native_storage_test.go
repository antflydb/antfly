package identity

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNativeCredentialReplicas(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	records := make(map[string]sealedEntry)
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
			send(w, 200, records[r.URL.Query().Get("key")])
		case "PUT":
			var in struct {
				Entries []credentialChange
				Collect bool
			}
			if json.NewDecoder(r.Body).Decode(&in) != nil || len(in.Entries) == 0 && !in.Collect {
				w.WriteHeader(400)
				return
			}
			for _, e := range in.Entries {
				if records[e.Key].Version != e.Expected {
					w.WriteHeader(409)
					return
				}
			}
			for _, e := range in.Entries {
				if e.Observe {
					continue
				}
				if e.Version == "" {
					delete(records, e.Key)
				} else {
					records[e.Key] = e.sealedEntry
				}
			}
			if failed {
				w.WriteHeader(503)
				return
			}
			send(w, 200, map[string]bool{"committed": true})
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
		t.Cleanup(func() { _ = s.Close() })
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
	if strings.Contains(records["device:"+key].Sealed, challenge.PKCE) || len(records) != 3 {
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
	// Independent keys must never share a ciphertext or a global revision.
	pending, otherKey := digest(RandomID()), digest(RandomID())
	check(first.CreateDevice(ctx, pending, digest(RandomID()), false, time.Now().Add(time.Minute)))
	check(first.CreateDevice(ctx, otherKey, digest(RandomID()), false, time.Now().Add(time.Minute)))
	if _, err := first.RedeemDevice(ctx, pending, "", time.Now()); err != ErrPending {
		t.Fatal(err)
	}
	if _, err := second.RedeemDevice(ctx, pending, "", time.Now()); err != ErrSlowDown {
		t.Fatal(err)
	}
	mu.Lock()
	records["device:"+otherKey] = records["device:"+pending]
	mu.Unlock()
	if _, err := first.RedeemDevice(ctx, otherKey, "", time.Now()); err != ErrUnavailable {
		t.Fatal("swapped record", err)
	}
	other := scope
	other.Audience = "other"
	if _, err := cfg.open(ctx, other, api.Client().Transport); !errors.Is(err, ErrUnavailable) {
		t.Fatal("scope mismatch", err)
	}
	mu.Lock()
	wrong := records[scopeKey]
	wrong.Version = digest(RandomID())[:32]
	records[scopeKey] = wrong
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

func TestNativeRosterCollectionAfterDeactivation(t *testing.T) {
	const id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	drained := make(chan struct{})
	var calls int
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer collector" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.URL.Path {
		case "/provision":
			send(w, 200, map[string]string{"id": id, "revision": "2"})
		case "/maintenance":
			calls++
			send(w, 200, map[string]any{"more": calls == 1, "processed": 8})
			if calls == 2 {
				close(drained)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()
	ctx, cancel := context.WithCancel(t.Context())
	s := &nativeStore{base: api.URL + "/", token: "collector", client: api.Client(), stop: cancel, done: make(chan struct{}), cleanup: make(chan struct{}, 1)}
	go s.collect(ctx)
	defer s.Close()
	_, err := s.Apply(ctx, DirectoryChange{Kind: Users, ID: id, Revision: 1, Resource: Resource{Active: new(false)}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("collector did not drain the deactivation queue")
	}
}

func TestNativeRetryRequiresDefiniteContention(t *testing.T) {
	for _, code := range []string{"conflict", "catalog_contention", "unavailable"} {
		t.Run(code, func(t *testing.T) {
			var requests []string
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID       string `json:"operation_id"`
					Revision string `json:"resource_revision"`
				}
				if r.URL.Path != "/provision" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Revision != "0" || !nativeID(req.ID) {
					t.Error("expected scoped create")
				}
				requests = append(requests, req.ID)
				if len(requests) == 1 {
					status := 409
					if code == "unavailable" {
						status = 503
					}
					send(w, status, map[string]string{"code": code})
					return
				}
				send(w, 200, map[string]string{"id": req.ID, "revision": "17"})
			}))
			defer api.Close()
			s := &nativeStore{base: api.URL + "/", client: api.Client()}
			_, err := s.Apply(t.Context(), DirectoryChange{Kind: Users, Resource: Resource{Name: "a", External: "b"}})
			if code == "catalog_contention" {
				if err != nil || len(requests) != 2 || requests[0] != requests[1] {
					t.Fatal("bad retry", err, requests)
				}
			} else if err == nil || len(requests) != 1 {
				t.Fatal("unexpected retry", err, requests)
			}
		})
	}
}
