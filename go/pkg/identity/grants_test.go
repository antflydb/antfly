package identity

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-jose/go-jose/v4"
)

type delayedIssuer struct {
	testRefreshIssuer
	delay time.Duration
}

func (i delayedIssuer) Issue(id Identity, clientID string, at time.Time) (string, error) {
	time.Sleep(i.delay)
	return i.testRefreshIssuer.Issue(id, clientID, at)
}

func TestTokenRemainingLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sessions := &memorySessions{items: map[string]*Device{}}
		s := Service{
			dir: &Directory{data: records{
				Users:    map[string]Resource{"u": {ID: "u", External: "subject", Active: new(true)}},
				Versions: map[string]uint64{"u": 1},
			}},
			credentials: &localCredentials{sessions: sessions},
			assignments: Assignments{Manual: map[string][]string{"u": {"reader"}}},
			audit:       slog.New(slog.DiscardHandler),
		}
		redeem := func(delay time.Duration) *httptest.ResponseRecorder {
			s.issuer = delayedIssuer{delay: delay}
			sessions.items[digest("approved")] = &Device{Subject: "subject", UserID: "u", Version: 1, Expires: time.Now().Add(2 * Lifetime)}
			form := url.Values{"grant_type": {deviceGrant}, "client_id": {client}, "device_code": {"approved"}}
			r := httptest.NewRequest("POST", "/token", strings.NewReader(form.Encode()))
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			s.token(w, r)
			return w
		}
		w := redeem(10*time.Second + 100*time.Millisecond)
		var token struct {
			Expires int `json:"expires_in"`
		}
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &token) != nil || token.Expires != 289 {
			t.Errorf("issuer advertised the wrong remaining lifetime: %d %s", w.Code, w.Body)
		}
		w = redeem(Lifetime)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "temporarily_unavailable") || sessions.items[digest("approved")] == nil {
			t.Fatalf("expired token released or approval consumed: %d %s", w.Code, w.Body)
		}
	})
}

func TestFileCheckedDeviceAndRefreshRetry(t *testing.T) {
	now := time.Now()
	store, err := openGrants(filepath.Join(t.TempDir(), "grants"), "issuer")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	key, initial := digest(RandomID()), digest(RandomID())
	sessions := &memorySessions{items: map[string]*Device{key: {UserID: "fixture", Subject: "user", Version: 1, Offline: true, Expires: now.Add(time.Minute)}}}
	file := &localCredentials{grantStore: store, sessions: sessions}
	ctx := t.Context()
	if _, err := file.RedeemDeviceChecked(ctx, key, initial, now, func(context.Context, Device) (Identity, error) {
		if !sessions.mu.TryLock() {
			t.Fatal("held sessions lock during signing")
		}
		sessions.mu.Unlock()
		return Identity{}, ErrUnavailable
	}); !errors.Is(err, ErrUnavailable) || len(store.data.Refresh) != 0 {
		t.Fatal("signer outage consumed approval or minted a grant", err)
	}
	if _, err := file.RedeemDeviceChecked(ctx, key, initial, now, func(context.Context, Device) (Identity, error) {
		return Identity{Subject: "fixture"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := &Directory{broken: true, data: records{Users: map[string]Resource{"fixture": {ID: "fixture", External: "user", Active: new(true)}}, Versions: map[string]uint64{"fixture": 1}}}
	service := Service{dir: dir, credentials: file, issuer: testRefreshIssuer{}, assignments: Assignments{Manual: map[string][]string{"fixture": {"reader"}}}}
	prepare := func(ctx context.Context, d Device) (Identity, error) {
		token, err := service.prepareToken(ctx, d, true)
		return token.user, err
	}
	next := digest(RandomID())
	if err := file.RotateRefreshChecked(ctx, initial, next, now, prepare); !errors.Is(err, ErrUnavailable) {
		t.Fatal("broken directory", err)
	}
	dir.broken = false
	if err := file.RotateRefreshChecked(ctx, initial, next, now, prepare); err != nil {
		t.Fatal("lost family", err)
	}
	dir.data.Users["fixture"] = Resource{ID: "fixture", External: "user", Active: new(false)}
	if err := file.RotateRefreshChecked(ctx, next, digest(RandomID()), now, prepare); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("inactive user", err)
	}
}

func TestConcurrentCheckedDeviceRedemption(t *testing.T) {
	now := time.Now()
	store, err := openGrants(filepath.Join(t.TempDir(), "grants"), "issuer")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	key := digest(RandomID())
	sessions := &memorySessions{items: map[string]*Device{key: {UserID: "fixture", Subject: "user", Version: 1, Offline: true, Expires: now.Add(time.Minute)}}}
	file := &localCredentials{grantStore: store, sessions: sessions}
	ctx := t.Context()
	ready, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	first := make(chan error, 1)
	go func() {
		_, err := file.RedeemDeviceChecked(ctx, key, digest(RandomID()), now, func(context.Context, Device) (Identity, error) {
			close(ready)
			<-release
			return Identity{Subject: "fixture"}, nil
		})
		first <- err
	}()
	select {
	case <-ready:
	case err := <-first:
		t.Fatal("first redemption skipped preparation", err)
	case <-time.After(5 * time.Second):
		t.Fatal("preparation blocked")
	}
	winner := digest(RandomID())
	if _, err := file.RedeemDeviceChecked(ctx, key, winner, now, func(context.Context, Device) (Identity, error) {
		return Identity{Subject: "fixture"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	unblock()
	if err := <-first; !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("concurrent device redemption", err)
	}
	if len(store.data.Refresh) != 1 || store.data.Refresh[winner].UserID != "fixture" {
		t.Fatal("only the winning redemption may create a grant")
	}
}

func TestCheckedRefreshPreparesOutsideFileLockAndRechecksGrant(t *testing.T) {
	store, err := openGrants(filepath.Join(t.TempDir(), "grants"), "issuer")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	now := time.Now()
	login := Device{UserID: "account", Subject: "upstream", Version: 2, Expires: now.Add(time.Minute)}
	key, next := digest(RandomID()), digest(RandomID())
	if err := store.issue(login, key, now); err != nil {
		t.Fatal(err)
	}
	outage := func(context.Context, Device) (Identity, error) { return Identity{}, ErrUnavailable }
	if err := store.RotateRefreshChecked(t.Context(), key, next, now, outage); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}

	// The failed preparation did not consume the grant. A logout that
	// completes during the second preparation must still win.
	started := make(chan struct{})
	release := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- store.RotateRefreshChecked(t.Context(), key, next, now, func(context.Context, Device) (Identity, error) {
			close(started)
			<-release
			return Identity{}, nil
		})
	}()
	select {
	case err := <-result:
		t.Fatal("grant was consumed", err)
	case <-started:
	}
	revoked := make(chan error, 1)
	go func() { revoked <- store.RevokeRefresh(t.Context(), key, now) }()
	select {
	case err := <-revoked:
		close(release)
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("signer blocked logout")
	}
	if err := <-result; !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("stale rotation", err)
	}
	if _, err := store.RotateRefresh(t.Context(), next, digest(RandomID()), now); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("unexpected successor", err)
	}
}

func TestRestartAndRefreshReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grants")
	s, err := openGrants(path, "issuer")
	if err != nil {
		t.Fatal(err)
	}
	if other, err := openGrants(path, "issuer"); err == nil {
		other.close()
		t.Fatal("two writers")
	}
	now := time.Now()
	id := RandomID()
	if err := s.ConsumeAssertion(t.Context(), digest("saml\x00"+id), now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	login := Device{UserID: "account", Subject: "upstream", Version: 2, SSO: []string{"old"}, Expires: now.Add(time.Minute)}
	token := RandomID()
	err = s.issue(login, digest(token), now)
	if err != nil {
		t.Fatal(err)
	}
	second := RandomID()
	err = s.issue(login, digest(second), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || bytes.Contains(b, []byte(token)) || bytes.Contains(b, []byte(id)) {
		t.Fatal("unsafe grant state")
	}
	if other, err := openGrants(path, "other"); err == nil {
		other.close()
		t.Fatal("wrong realm")
	}
	s, err = openGrants(path, "issuer")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if !errors.Is(s.ConsumeAssertion(t.Context(), digest("saml\x00"+id), now.Add(time.Minute)), ErrReplay) {
		t.Fatal("assertion replay after restart")
	}
	var wg sync.WaitGroup
	rotated := make(chan string, 2)
	for range 2 {
		wg.Go(func() {
			next := RandomID()
			d, err := s.RotateRefresh(t.Context(), digest(token), digest(next), now)
			if err == nil {
				if len(d.SSO) != 0 || d.Version != 2 || !d.Expires.Equal(now.Add(RefreshLifetime)) {
					t.Error("stale claims or sliding deadline")
				}
				rotated <- next
			} else if !errors.Is(err, ErrReplay) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(rotated) != 1 {
		t.Fatal("expected exactly one successful rotation")
	}
	if _, err := s.RotateRefresh(t.Context(), digest(<-rotated), digest(RandomID()), now); err == nil {
		t.Fatal("replay did not revoke login")
	}
	last := RandomID()
	_, err = s.RotateRefresh(t.Context(), digest(second), digest(last), now)
	if err != nil {
		t.Fatal("other login affected", err)
	}
	if err := s.RevokeRefresh(t.Context(), digest(last), now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RotateRefresh(t.Context(), digest(last), digest(RandomID()), now); err == nil {
		t.Fatal("revoked token accepted")
	}
	expired := RandomID()
	err = s.issue(login, digest(expired), now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RotateRefresh(t.Context(), digest(expired), digest(RandomID()), now.Add(RefreshLifetime)); err == nil {
		t.Fatal("expired family")
	}
}

type deviceResponseBody struct {
	io.Reader
	closed bool
}

func (b *deviceResponseBody) Close() error { b.closed = true; return nil }

func TestDeviceAuthorizationResponseLifetime(t *testing.T) {
	const issuer = "https://login.example"
	const valid = `{"device_code":"d","user_code":"code","interval":1,"expires_in":30,"verification_uri":"https://login.example/activate"}`
	for _, tc := range []struct {
		label, body string
		status      int
	}{
		{"malformed", "{", 200}, {"unavailable", "temporarily unavailable", 503},
		{"trailing document", valid + "{}", 200},
		{"too large", valid + strings.Repeat(" ", (1<<20)-len(valid)+1), 200},
	} {
		t.Run(tc.label, func(t *testing.T) {
			body := &deviceResponseBody{Reader: strings.NewReader(tc.body)}
			type requestKey struct{}
			ctx := context.WithValue(t.Context(), requestKey{}, "device")
			s := Session{Issuer: issuer, Transport: deadlineProbe(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				if r.Context().Value(requestKey{}) != "device" {
					t.Error("lost caller context during device authorization")
				}
				return &http.Response{StatusCode: tc.status, Body: body, Header: make(http.Header)}, nil
			})}
			cfg, h, err := s.config()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.startDevice(ctx, h, cfg, false); err == nil || !body.closed {
				t.Errorf("err=%v, device response closed=%t", err, body.closed)
			}
		})
	}
}

func TestDeviceAuthorizationCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := Session{Issuer: "https://login.example", Transport: deadlineProbe(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			cancel()
			<-r.Context().Done()
			return nil, r.Context().Err()
		})}
		start := time.Now()
		if _, err := s.Authorize(ctx, io.Discard, false); !errors.Is(err, context.Canceled) || time.Since(start) != 0 {
			t.Fatalf("cancellation returned %v after %s", err, time.Since(start))
		}
	})
}

type brokenPrompt struct{ err error }

func (p brokenPrompt) Write([]byte) (int, error) { return 0, p.err }

func TestAuthorizeRequiresUsableChallengeAndPrompt(t *testing.T) {
	writeErr := errors.New("prompt unavailable")
	for _, tc := range []struct {
		name, device     string
		interval, expiry int64
		prompt           io.Writer
		want             error
	}{
		{"prompt failed", "device", 1, 30, brokenPrompt{writeErr}, writeErr},
		{"missing code", "", 1, 30, io.Discard, errExchange},
		{"missing expiry", "device", 1, 0, io.Discard, errExchange},
		{"expired", "device", 1, -1, io.Discard, errExchange},
		{"interval beyond lifetime", "device", 60, 30, io.Discard, errExchange},
		{"negative interval", "device", -1, 30, io.Discard, errExchange},
		{"overflowing interval", "device", 1 << 62, 30, io.Discard, errExchange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const issuer = "https://login.example"
				var polls int
				s := Session{Issuer: issuer, Transport: deadlineProbe(func(r *http.Request) (*http.Response, error) {
					defer r.Body.Close()
					w := httptest.NewRecorder()
					if r.URL.Path == "/device" {
						send(w, http.StatusOK, map[string]any{"device_code": tc.device, "user_code": "challenge",
							"interval": tc.interval, "verification_uri": issuer + "/activate", "expires_in": tc.expiry})
					} else {
						polls++
						failure(w, "access_denied")
					}
					return w.Result(), nil
				})}
				start := time.Now()
				_, err := s.Authorize(t.Context(), tc.prompt, false)
				if !errors.Is(err, tc.want) || polls != 0 || time.Since(start) != 0 {
					t.Errorf("got %v, polls=%d, elapsed=%s", err, polls, time.Since(start))
				}
			})
		})
	}
}

func TestSessionClient(t *testing.T) {
	rotating := make(chan struct{})
	finish := make(chan struct{})
	var calls, revocations atomic.Int32
	var server *httptest.Server
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.PostFormValue("client_id") != client {
			t.Error("wrong client")
		}
		switch r.URL.Path {
		case "/device":
			if r.PostFormValue("scope") != "offline_access" {
				t.Error("scope")
			}
			send(w, 200, map[string]any{"device_code": "device", "user_code": "challenge", "interval": 1, "verification_uri": server.URL + "/activate", "expires_in": 30})
		case "/token":
			switch r.PostFormValue("grant_type") {
			case deviceGrant:
				send(w, 200, map[string]any{"access_token": "first", "refresh_token": "original", "expires_in": 300, "token_type": "Bearer"})
			case "refresh_token":
				if r.PostFormValue("refresh_token") != "original" {
					t.Error("wrong refresh token")
				}
				if calls.Add(1) == 1 {
					close(rotating)
					select {
					case <-finish:
					case <-r.Context().Done():
						return
					}
				}
				send(w, 200, map[string]any{"access_token": "new", "refresh_token": "rotated", "expires_in": 300, "token_type": "Bearer"})
			default:
				t.Error("unknown grant")
			}
		case "/revoke":
			if r.PostFormValue("token") != "rotated" {
				t.Error("wrong revocation")
			}
			revocations.Add(1)
		default:
			t.Error("unknown endpoint")
		}
	}))
	defer server.Close()
	s := Session{Issuer: server.URL, File: filepath.Join(t.TempDir(), "login"), Transport: server.Client().Transport}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var prompt bytes.Buffer
	if _, err := s.Authorize(ctx, &prompt, true); err != nil || strings.Contains(prompt.String(), "original") {
		t.Fatal("authorize", err)
	}
	var saved savedLogin
	if err := readPrivate(s.File, &saved); err != nil {
		t.Fatal(err)
	}
	saved.Token.Expiry = time.Now().Add(time.Second)
	if err := writePrivate(s.File, saved); err != nil {
		t.Fatal(err)
	}
	other := s
	other.Issuer = "https://other.example"
	if _, _, _, err := other.DatabaseCredential(ctx); err == nil {
		t.Fatal("wrong issuer")
	}
	// The initiating request can leave during an exchange. Remaining
	// clients must still share that exchange and its published successor.
	first, stop := context.WithCancel(ctx)
	defer stop()
	exited := make(chan error, 1)
	go func() { _, err := s.Token(first); exited <- err }()
	select {
	case <-rotating:
	case <-ctx.Done():
		close(finish)
		t.Fatal(ctx.Err())
	}
	stop()
	err := <-exited
	close(finish)
	if !errors.Is(err, context.Canceled) {
		t.Fatal("first reader", err)
	}
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			name, password, until, err := s.DatabaseCredential(ctx)
			if err != nil || name != "__antfly_oauth__" || password != "new" || !until.After(time.Now()) {
				t.Error("invalid refreshed login", err)
			}
		})
	}
	wg.Wait()
	if err := s.Logout(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.DatabaseCredential(ctx); !errors.Is(err, ErrNoSession) || calls.Load() != 1 || revocations.Load() != 1 {
		t.Fatal("login was not rotated and revoked exactly once")
	}
}

func TestLimitsAndAudit(t *testing.T) {
	var log bytes.Buffer
	sessions := &memorySessions{}
	s := &Service{credentials: &localCredentials{sessions: sessions}, audit: slog.New(slog.NewJSONHandler(&log, nil)), mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /token", s.token)
	s.traffic.limit = 2
	secret := RandomID()
	sessions.items = map[string]*Device{digest(secret): {Expires: time.Now().Add(time.Minute)}}
	for _, expected := range []string{"authorization_pending", "slow_down", "temporarily_unavailable"} {
		form := url.Values{"client_id": {client}, "grant_type": {deviceGrant}, "device_code": {secret}}
		req := httptest.NewRequest("POST", "/token", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, req)
		if !strings.Contains(w.Body.String(), expected) {
			t.Fatal(expected)
		}
		if expected == "temporarily_unavailable" && (w.Code != 429 || w.Header().Get("Retry-After") == "") {
			t.Fatal("limit")
		}
	}
	w := httptest.NewRecorder()
	s.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `outcome="limited"} 1`) || strings.Contains(log.String()+w.Body.String(), secret) {
		t.Fatal("metrics or audit")
	}
	w = httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 404 {
		t.Fatal("public metrics")
	}
}

func TestOverlappingKeys(t *testing.T) {
	active, _ := rsa.GenerateKey(rand.Reader, 2048)
	next, _ := rsa.GenerateKey(rand.Reader, 2048)
	current := Issuer{Key: active}
	future := Issuer{Key: next}
	file := filepath.Join(t.TempDir(), "keys")
	for i, k := range []jose.JSONWebKey{current.PublicKey(), {Key: next, Algorithm: "RS256", Use: "sig", KeyID: "private"}, future.PublicKey()} {
		a := Adapters{Tokens: current}
		b, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{k}})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, b, 0600); err != nil {
			t.Fatal(err)
		}
		err = withAdditionalKeys(&a, file)
		if (err == nil) != (i == 2) {
			t.Fatal("unexpected key validation", err)
		}
		if err == nil && len(a.Tokens.Keys().Keys) != 2 {
			t.Fatal("missing overlap")
		}
	}
}

func TestInvalidServiceSettings(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	cfg := Config{Issuer: "https://login.example", Audience: "antfly", SAMLMetadataFile: filepath.Join(root, "missing.xml"), DirectoryFile: filepath.Join(root, "directory")}
	for _, change := range []func(*Config){
		func(c *Config) { c.GrantFile = c.DirectoryFile },
		func(c *Config) { c.GrantFile = c.DirectoryFile + ".lock" },
		func(c *Config) { c.SigningKeyFile = c.DirectoryFile + ".grants" },
		func(c *Config) { c.RequestsPerMinute = -1 },
		func(c *Config) { c.OIDCIssuer = "https://second.example" },
		func(c *Config) { c.Issuer = "https://user@login.example" },
		func(c *Config) { c.Issuer = "https://:443" },
	} {
		invalid := cfg
		change(&invalid)
		_, err := New(t.Context(), invalid, Issuer{Key: key}, RandomID(), "")
		if err == nil || errors.Is(err, os.ErrNotExist) {
			t.Fatal("invalid settings reached provider initialization")
		}
	}
}

func TestLedgerRefusesCorruptState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if store, err := openGrants(path, "realm"); err == nil {
		store.close()
		t.Fatal("corrupt ledger opened")
	}
}

func TestRefreshCanceledDuringPreparation(t *testing.T) {
	g, err := openGrants(filepath.Join(t.TempDir(), "grants"), "issuer")
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	now := time.Now()
	first, next := digest("first"), digest("next")
	if err := g.issue(Device{UserID: "account", Subject: "upstream", Expires: now.Add(time.Minute)}, first, now); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = g.RotateRefreshChecked(ctx, first, next, now, func(context.Context, Device) (Identity, error) {
		cancel()
		return Identity{}, nil
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("canceled rotation: %v", err)
	}
	if _, err := g.RotateRefresh(t.Context(), first, next, now); err != nil {
		t.Fatalf("cancellation consumed the original grant: %v", err)
	}
}

func TestRefreshDeadlineDuringPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, err := openGrants(filepath.Join(t.TempDir(), "grants"), "issuer")
		if err != nil {
			t.Fatal(err)
		}
		defer g.close()
		now := time.Now()
		first, next := digest("first"), digest("next")
		if err := g.issue(Device{UserID: "account", Subject: "upstream", Expires: now.Add(time.Minute)}, first, now); err != nil {
			t.Fatal(err)
		}
		err = g.RotateRefreshChecked(t.Context(), first, next, now, func(context.Context, Device) (Identity, error) {
			time.Sleep(RefreshLifetime)
			return Identity{}, nil
		})
		if !errors.Is(err, ErrInvalidGrant) {
			t.Errorf("expired during prepare: %v", err)
		}
		if _, found := g.data.Refresh[next]; found {
			t.Error("expired grant wrote a successor")
		}
	})
}

func TestMissingGrantAndRepeatedAssertionAvoidSnapshot(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	g := &grantStore{data: ledger{Binding: "test", Replays: make(map[string]time.Time), Refresh: make(map[string]refreshRecord)}}
	for i := range 1024 {
		key := digest(strconv.Itoa(i))
		g.data.Refresh[key] = refreshRecord{Until: now.Add(time.Hour)}
		g.data.Replays[key] = now.Add(time.Hour)
	}
	missing, known := digest("absent"), digest("1")
	if n := testing.AllocsPerRun(10, func() {
		if err := g.RevokeRefresh(ctx, missing, now); err != ErrInvalidGrant {
			t.Fatal(err)
		}
		if err := g.ConsumeAssertion(ctx, known, now.Add(time.Minute)); err != ErrReplay {
			t.Fatal(err)
		}
	}); n > 2 {
		t.Errorf("read-only ledger lookups allocated %g times", n)
	}
}
