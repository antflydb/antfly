package identity

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

type testRefreshIssuer struct{ TokenIssuer }

func (testRefreshIssuer) Issue(id Identity, _ string, _ time.Time) (string, error) {
	return "signed-" + id.AuthorizationRevision, nil
}

func TestNativeCredentialReplicas(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	records := make(map[string]sealedEntry)
	token := RandomID()
	directory := digest(RandomID())[:32]
	failed := false
	userID := digest("user")[:32]
	revision := ""
	guarded := 0
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(401)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/identity/v1/directories/"+directory+"/resolve" {
			if revision == "" {
				w.WriteHeader(503)
				return
			}
			send(w, 200, map[string]any{"user": nativeResource{ID: userID, Identity: external{"saml:test", "subject"}, Active: new(true)}, "roles": []string{"reader"}, "authorization_revision": revision, "credential_generation": "4"})
			return
		}
		if r.URL.Path != "/identity/v1/directories/"+directory+"/credentials" {
			w.WriteHeader(404)
			return
		}
		switch r.Method {
		case "GET":
			send(w, 200, records[r.URL.Query().Get("key")])
		case "PUT":
			var in struct {
				Account map[string]string
				Entries []credentialChange
				Collect bool
			}
			if json.NewDecoder(r.Body).Decode(&in) != nil || len(in.Entries) == 0 && !in.Collect {
				w.WriteHeader(400)
				return
			}
			if in.Account != nil {
				guarded++
				if in.Account["id"] != userID || in.Account["authorization_revision"] != revision || in.Account["credential_generation"] != "4" {
					t.Error("wrong account guard", in.Account)
				}
				if guarded == 1 {
					revision = "6"
					w.WriteHeader(409)
					return
				}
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
	rawKey := RandomID()
	key, code := digest(rawKey), digest(RandomID())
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
	d.Subject, d.UserID, d.Version = "subject", userID, 4
	check(first.ApproveDevice(ctx, key, d))
	service := Service{dir: first, credentials: second, issuer: testRefreshIssuer{}, audit: slog.Default()}
	exchange := func(form url.Values) map[string]string {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/token", nil)
		form.Set("client_id", client)
		req.PostForm = form
		service.token(rec, req)
		var body struct {
			Error   string
			Access  string `json:"access_token"`
			Refresh string `json:"refresh_token"`
		}
		check(json.Unmarshal(rec.Body.Bytes(), &body))
		return map[string]string{"error": body.Error, "access": body.Access, "refresh": body.Refresh}
	}
	device := url.Values{"grant_type": {deviceGrant}, "device_code": {rawKey}}
	if res := exchange(device); res["error"] != "temporarily_unavailable" || res["access"] != "" || res["refresh"] != "" {
		t.Fatal("device outage", res)
	}
	mu.Lock()
	revision = "5"
	mu.Unlock()
	issued := exchange(device)
	mu.Lock()
	attempts := guarded
	guarded, revision = 0, ""
	mu.Unlock()
	if issued["access"] != "signed-6" || issued["refresh"] == "" || attempts != 2 {
		t.Fatal("device did not retry from a fresh account", issued, attempts)
	}
	if _, err := first.RedeemDevice(ctx, key, digest(RandomID()), time.Now()); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("second redemption", err)
	}
	service.credentials = first
	refresh := func() map[string]string {
		return exchange(url.Values{"grant_type": {"refresh_token"}, "refresh_token": {issued["refresh"]}})
	}
	if res := refresh(); res["error"] != "temporarily_unavailable" || res["refresh"] != "" {
		t.Fatal("outage", res)
	}
	mu.Lock()
	revision = "5"
	mu.Unlock()
	res := refresh()
	mu.Lock()
	attempts = guarded
	mu.Unlock()
	if res["access"] != "signed-6" || res["refresh"] == "" || attempts != 2 {
		t.Fatal("refresh did not retry from a fresh account", res, attempts)
	}
	initial := digest(res["refresh"])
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

type deadlineProbe func(*http.Request) (*http.Response, error)

func (f deadlineProbe) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSCIMDeleteUsesOneSnapshot(t *testing.T) {
	id := strings.Repeat("a", 32)
	for _, tc := range []struct{ kind, op string }{{"Groups", "remove_group"}, {"Users", "deactivate_user"}} {
		t.Run(tc.kind, func(t *testing.T) {
			for _, status := range []int{http.StatusOK, http.StatusConflict} {
				var reads, writes int
				transport := deadlineProbe(func(r *http.Request) (*http.Response, error) {
					rec := httptest.NewRecorder()
					if r.Method == http.MethodGet {
						reads++
						if tc.kind == "Groups" && r.URL.Query().Get("members") != "false" {
							t.Fatal("delete fetched a roster")
						}
						resource := nativeResource{ID: id, Identity: external{"realm", "subject"}, Active: new(true), ExternalID: "group"}
						send(rec, 200, nativePage{Items: []nativeResource{resource}, Total: 1, Revision: "12"})
					} else {
						writes++
						var input struct {
							Revision string `json:"resource_revision"`
							Change   struct{ Op, ID string }
						}
						if json.NewDecoder(r.Body).Decode(&input) != nil || input.Change.Op != tc.op || input.Change.ID != id || input.Revision != "12" {
							t.Fatalf("wrong delete precondition: %+v", input)
						}
						send(rec, status, map[string]string{"id": id, "revision": "13"})
					}
					return rec.Result(), nil
				})
				store := &nativeStore{realm: "realm", base: "https://local.example/", client: &http.Client{Transport: transport}}
				h := scimHandler{store: store, token: sha256.Sum256([]byte("fixture")), audit: slog.Default()}
				req := httptest.NewRequest("DELETE", "/scim/v2/"+tc.kind+"/"+id, nil)
				req.Header.Set("Authorization", "Bearer fixture")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				want := http.StatusNoContent
				if status == http.StatusConflict {
					want = status
				}
				if reads != 1 || writes != 1 || rec.Code != want {
					t.Fatalf("reads=%d writes=%d status=%d want %d", reads, writes, rec.Code, want)
				}
			}
		})
	}
}

func TestSCIMRosterBudgetIncludesMetadata(t *testing.T) {
	group := nativeResource{ID: strings.Repeat("a", 32), ExternalID: "fixture", DisplayName: "Readers", Members: []string{}}
	for _, tc := range []struct {
		method, query, body string
		want                int
	}{
		{"PUT", "", `{"displayName":"Readers","members":[]}`, 200},
		{"PATCH", "", `{"Operations":[{"op":"replace","path":"displayName","value":"Writers"}]}`, 204},
		{"PATCH", "", `{"Operations":[{"op":"replace","path":"members","value":[]}]}`, 200},
		{"PATCH", "?attributes=members", `{"Operations":[{"op":"add","path":"members","value":[]}]}`, 200},
	} {
		t.Run(tc.method+tc.query, func(t *testing.T) {
			var readStarted, writeDeadline time.Time
			transport := deadlineProbe(func(r *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				if r.Method == http.MethodGet {
					readStarted = time.Now()
					send(rec, 200, nativePage{Revision: "1", Total: 1, Items: []nativeResource{group}})
				} else {
					writeDeadline, _ = r.Context().Deadline()
					send(rec, 200, provisionResult{ID: group.ID, Revision: "2", Group: &group})
				}
				return rec.Result(), nil
			})
			store := &nativeStore{base: "https://local.example/", client: &http.Client{Transport: transport}}
			h := scimHandler{store: store, token: sha256.Sum256([]byte("fixture")), audit: slog.Default()}
			req := httptest.NewRequest(tc.method, "/scim/v2/Groups/"+group.ID+tc.query, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer fixture")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want || readStarted.IsZero() || writeDeadline.IsZero() || writeDeadline.After(readStarted.Add(rosterTimeout)) {
				t.Fatalf("status %d, metadata started at %s, write expires at %s", rec.Code, readStarted, writeDeadline)
			}
		})
	}
}

func TestNativeRosterDeadline(t *testing.T) {
	var deadlines []time.Time
	transport := deadlineProbe(func(r *http.Request) (*http.Response, error) {
		until, ok := r.Context().Deadline()
		if !ok {
			t.Fatal("unbounded native request")
		}
		deadlines = append(deadlines, until)
		rec := httptest.NewRecorder()
		if len(deadlines) == 1 {
			send(rec, 409, map[string]string{"code": "catalog_contention"})
		} else {
			send(rec, 503, map[string]string{"code": "unavailable"})
		}
		return rec.Result(), nil
	})
	s := &nativeStore{base: "https://local.example/", client: &http.Client{Transport: transport}}
	at := time.Now()
	_, _ = s.provision(t.Context(), "", 0, map[string]any{"op": "put_group"})
	if len(deadlines) != 2 || !deadlines[0].Equal(deadlines[1]) || !deadlines[0].After(at.Add(nativeRequestTimeout)) || deadlines[0].After(at.Add(30*time.Second)) {
		t.Fatal("expected a shared bounded roster deadline", deadlines)
	}
	_, _ = s.provision(t.Context(), "", 0, map[string]any{"op": "put_user"})
	if len(deadlines) != 3 || deadlines[2].After(time.Now().Add(nativeRequestTimeout)) {
		t.Fatal("ordinary write deadline", deadlines)
	}
	caller, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	until, _ := caller.Deadline()
	_, _ = s.provision(caller, "", 0, map[string]any{"op": "patch_members"})
	if len(deadlines) != 4 || !deadlines[3].Equal(until) {
		t.Fatal("ignored upstream deadline", deadlines)
	}
}

func TestNativeGroupDoesNotEchoUnstoredUserAttributes(t *testing.T) {
	store := &nativeStore{base: "https://database.example/", client: &http.Client{Transport: deadlineProbe(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		t.Error("unexpected native write")
		w := httptest.NewRecorder()
		send(w, 200, map[string]string{"id": strings.Repeat("1", 32), "revision": "1"})
		return w.Result(), nil
	})}}
	for _, resource := range []Resource{{Name: "sam"}, {Region: "west"}, {Active: new(true)}} {
		resource.External, resource.Display = "eng", "Engineering"
		if got, err := store.Apply(t.Context(), DirectoryChange{Kind: Groups, Resource: resource}); err != ErrInvalid {
			t.Errorf("got %+v, %v", got, err)
		}
	}
}
