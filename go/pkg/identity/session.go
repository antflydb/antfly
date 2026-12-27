package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/antflydb/antfly/go/pkg/identity/internal/reauth"
	"github.com/gofrs/flock"
	"golang.org/x/oauth2"
	"golang.org/x/sync/singleflight"
)

// Session reads the same issuer-specific credential file as antfly-identity.
// Configure once before use. Each login is for one user and one issuer.
type Session struct {
	Issuer    string
	File      string
	Transport http.RoundTripper
}

var ErrLoginRequired = errors.New("run antfly-identity login for this issuer")
var ErrNoSession = errors.New("no saved device login")
var errExchange = errors.New("identity service exchange failed")

type savedLogin struct {
	Issuer string
	Token  oauth2.Token
}

func (s Session) config() (*oauth2.Config, *http.Client, error) {
	if !validHTTPS(s.Issuer, true) {
		return nil, nil, errors.New("expected HTTPS issuer origin")
	}
	cfg := &oauth2.Config{ClientID: client, Endpoint: oauth2.Endpoint{
		DeviceAuthURL: s.Issuer + "/device", TokenURL: s.Issuer + "/token", AuthStyle: oauth2.AuthStyleInParams}}
	h := &http.Client{Timeout: 20 * time.Second, Transport: s.Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return cfg, h, nil
}

func (s Session) loginPath() (string, error) {
	path := s.File
	if path == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		path = filepath.Join(dir, "antfly-identity", digest(s.Issuer)+".json")
	}
	return filepath.Abs(path)
}

// Session has value semantics. Share fills across copies without retaining
// refresh tokens or a permanent map of every login ever used by the process.
type cachedAccess struct {
	key     string
	file    os.FileInfo
	token   string
	expires time.Time
}

var accessSlots [64]atomic.Pointer[cachedAccess]
var accessSeed = maphash.MakeSeed()
var accessFills singleflight.Group

func (s Session) slot(path string) (string, *atomic.Pointer[cachedAccess]) {
	key := s.Issuer + "\x00" + path
	return key, &accessSlots[maphash.String(accessSeed, key)%uint64(len(accessSlots))]
}

func sameLoginFile(a, b os.FileInfo) bool {
	return os.SameFile(a, b) && a.Mode() == b.Mode() && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func warmAccess(slot *atomic.Pointer[cachedAccess], key, path string) *cachedAccess {
	a := slot.Load()
	if a == nil || a.key != key {
		return nil
	}
	// All participating writers publish by rename. Verify file identity,
	// permissions and freshness on every hit, including cross-process logout.
	info, err := os.Lstat(path)
	if err == nil && sameLoginFile(a.file, info) && a.expires.After(time.Now().Add(30*time.Second)) {
		return a
	}
	slot.CompareAndSwap(a, nil)
	return nil
}

func (s Session) locked(ctx context.Context, run func(string, *savedLogin) error) error {
	path, err := s.loginPath()
	if err != nil {
		return err
	}
	return s.lockPath(ctx, path, run)
}

func (s Session) lockPath(ctx context.Context, path string, run func(string, *savedLogin) error) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock := flock.New(path + ".lock")
	ok, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil || !ok {
		return errors.New("could not lock identity session")
	}
	defer lock.Unlock()
	key, slot := s.slot(path)
	if a := slot.Load(); a != nil && a.key == key {
		slot.CompareAndSwap(a, nil)
	}
	current, err := s.readLogin(path)
	if err != nil {
		return err
	}
	return run(path, current)
}

func (s Session) readLogin(path string) (*savedLogin, error) {
	var current savedLogin
	if err := readPrivate(path, &current); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if current.Issuer != s.Issuer || current.Token.RefreshToken == "" {
		return nil, errors.New("invalid session file or issuer mismatch")
	}
	return &current, nil
}

func usable(t *oauth2.Token) bool {
	return t != nil && t.AccessToken != "" && strings.EqualFold(t.TokenType, "Bearer") && t.Expiry.After(time.Now().Add(30*time.Second))
}

// The pinned oauth2 DeviceAuth helper sends a request without the caller's
// context and leaves its response open. Own this one exchange so cancellation
// and response lifetime match the rest of the client. Keep oauth2 polling.
func (s Session) startDevice(ctx context.Context, h *http.Client, cfg *oauth2.Config, save bool) (*oauth2.DeviceAuthResponse, error) {
	form := url.Values{"client_id": {cfg.ClientID}}
	if save {
		form.Set("scope", "offline_access")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Endpoint.DeviceAuthURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, errExchange
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	start := time.Now()
	resp, err := h.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errExchange
	}
	defer resp.Body.Close()
	const limit = 1 << 20
	if resp.StatusCode != http.StatusOK || resp.ContentLength > limit {
		return nil, errExchange
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var challenge deviceChallenge
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &challenge) != nil ||
		challenge.VerificationURI != s.Issuer+"/activate" || challenge.DeviceCode == "" ||
		challenge.UserCode == "" || strings.ContainsAny(challenge.UserCode, "\x1b\r\n") {
		return nil, errExchange
	}
	if challenge.Interval == 0 {
		challenge.Interval = defaultPollSeconds
	}
	// Check seconds before conversion. DeviceAccessToken uses a ticker.
	lifetime := min(challenge.ExpiresIn, int64(deviceLifetime/time.Second))
	if challenge.Interval < 0 || challenge.Interval >= lifetime {
		return nil, errExchange
	}
	expiry := start.Add(time.Duration(lifetime) * time.Second)
	if !time.Now().Add(time.Duration(challenge.Interval) * time.Second).Before(expiry) {
		return nil, errExchange
	}
	return &oauth2.DeviceAuthResponse{DeviceCode: challenge.DeviceCode, UserCode: challenge.UserCode,
		VerificationURI: challenge.VerificationURI, Expiry: expiry, Interval: challenge.Interval}, nil
}

// Authorize runs the browser flow. When save is false the token is one-shot
// and the session file is untouched. Only the access token is returned.
func (s Session) Authorize(ctx context.Context, prompt io.Writer, save bool) (string, error) {
	cfg, h, err := s.config()
	if err != nil {
		return "", err
	}
	if prompt == nil {
		return "", ErrInvalid
	}
	code, err := s.startDevice(ctx, h, cfg, save)
	if err != nil {
		return "", err
	}
	if _, err := fmt.Fprintf(prompt, "Visit %s and enter %s\n", code.VerificationURI, code.UserCode); err != nil {
		return "", err
	}
	ctx = context.WithValue(ctx, oauth2.HTTPClient, h)
	t, err := cfg.DeviceAccessToken(ctx, code)
	if err != nil || !usable(t) {
		return "", errExchange
	}
	if save {
		if t.RefreshToken == "" {
			return "", errExchange
		}
		err = s.locked(ctx, func(path string, prev *savedLogin) error {
			if prev != nil {
				if err := s.revoke(ctx, h, prev.Token.RefreshToken); err != nil {
					return err
				}
			}
			return writePrivate(path, savedLogin{s.Issuer, *t})
		})
		if err != nil {
			_ = s.revoke(ctx, h, t.RefreshToken)
			return "", err
		}
	}
	return t.AccessToken, nil
}

// Token adapts a saved login to the HTTP SDK's WithTokenSource.
func (s Session) Token(ctx context.Context) (string, error) {
	_, access, _, err := s.DatabaseCredential(ctx)
	return access, err
}

// Refresh obtains a successor only if rejected is still the saved token.
// Use only after a stale-authorization response from the database.
func (s Session) Refresh(ctx context.Context, rejected string) (string, error) {
	if rejected == "" {
		return "", ErrInvalid
	}
	return s.Token(reauth.WithRejected(ctx, reauth.Of(rejected)))
}

// DatabaseCredential is non-interactive. Share one Session across pool connections.
// The caller must discard the pool on logout or account changes.
func (s Session) DatabaseCredential(ctx context.Context) (username, password string, sessionEnd time.Time, err error) {
	if err := ctx.Err(); err != nil {
		return "", "", time.Time{}, err
	}
	path, err := s.loginPath()
	if err != nil {
		return "", "", time.Time{}, err
	}
	key, slot := s.slot(path)
	rejected := reauth.Rejected(ctx)
	stale := func(token string) bool { return rejected != (reauth.Fingerprint{}) && rejected == reauth.Of(token) }
	a := warmAccess(slot, key, path)
	if a == nil || stale(a.token) {
		// A normal expiry fill must not satisfy a waiter that has observed
		// an explicit rejection. The file lock fences all rotation paths.
		fillKey := key
		if rejected != (reauth.Fingerprint{}) {
			fillKey += "\x00" + string(rejected[:])
		}
		done := accessFills.DoChan(fillKey, func() (any, error) {
			if hit := warmAccess(slot, key, path); hit != nil && !stale(hit.token) {
				return hit, nil
			}
			// The first waiter may leave while another is using the same
			// rotation. Bound the exchange independently of any one waiter.
			fill, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			defer cancel()
			return s.fillAccess(fill, path, key, slot, stale)
		})
		select {
		case <-ctx.Done():
			return "", "", time.Time{}, ctx.Err()
		case result := <-done:
			if result.Err != nil {
				return "", "", time.Time{}, result.Err
			}
			a = result.Val.(*cachedAccess)
		}
	}
	return "__antfly_oauth__", a.token, a.expires, nil
}

func (s Session) fillAccess(ctx context.Context, path, key string, slot *atomic.Pointer[cachedAccess], stale func(string) bool) (*cachedAccess, error) {
	cfg, h, err := s.config()
	if err != nil {
		return nil, err
	}
	// Cold readers can also skip the lock. Verify that the same private
	// file was published throughout the read before caching its token.
	before, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNoSession
	}
	if err != nil {
		return nil, err
	}
	saved, err := s.readLogin(path)
	if err != nil {
		return nil, err
	}
	if saved != nil && usable(&saved.Token) && !stale(saved.Token.AccessToken) {
		if after, err := os.Lstat(path); err == nil && sameLoginFile(before, after) {
			a := &cachedAccess{key: key, file: after, token: saved.Token.AccessToken, expires: saved.Token.Expiry}
			slot.Store(a)
			return a, nil
		}
	}
	// A different process may already have refreshed. Re-read under the
	// exclusive lock before consuming any one-time token.
	var a *cachedAccess
	err = s.lockPath(ctx, path, func(path string, login *savedLogin) error {
		if login == nil {
			return ErrNoSession
		}
		t := &login.Token
		if !usable(t) || stale(t.AccessToken) {
			// Force refresh even during the last 30 seconds. Never retry a failed
			// one-time exchange implicitly or expose a provider response in an error.
			ctx = context.WithValue(ctx, oauth2.HTTPClient, h)
			next, err := cfg.TokenSource(ctx, &oauth2.Token{RefreshToken: t.RefreshToken}).Token()
			if err != nil {
				var failure *oauth2.RetrieveError
				if errors.As(err, &failure) && failure.ErrorCode == "invalid_grant" {
					return ErrLoginRequired
				}
				return errExchange
			}
			if !usable(next) || next.RefreshToken == "" || next.RefreshToken == t.RefreshToken {
				return ErrLoginRequired
			}
			if err := writePrivate(path, savedLogin{s.Issuer, *next}); err != nil {
				_ = s.revoke(ctx, h, next.RefreshToken)
				return err
			}
			t = next
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		a = &cachedAccess{key: key, file: info, token: t.AccessToken, expires: t.Expiry}
		slot.Store(a)
		return nil
	})
	return a, err
}

func (s Session) revoke(ctx context.Context, h *http.Client, refresh string) error {
	body := url.Values{"client_id": {client}, "token": {refresh}}
	req, err := http.NewRequestWithContext(ctx, "POST", s.Issuer+"/revoke", strings.NewReader(body.Encode()))
	if err != nil {
		return errExchange
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := h.Do(req)
	if err != nil {
		return errExchange
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return errExchange
	}
	return nil
}

// Logout always clears the local credential, even when revocation fails.
func (s Session) Logout(ctx context.Context) error {
	_, h, err := s.config()
	if err != nil {
		return err
	}
	return s.locked(ctx, func(path string, prev *savedLogin) error {
		if prev == nil {
			return nil
		}
		err := s.revoke(ctx, h, prev.Token.RefreshToken)
		if err != nil {
			err = errors.New("remote revocation failed")
		}
		return errors.Join(err, os.Remove(path))
	})
}

// DatabaseTransport authenticates requests to one verified database origin.
// Stale revisions rotate the saved token. Only bodyless GET/HEAD requests
// are replayed, at most once. Caller-supplied authorization is left alone.
func (s Session) DatabaseTransport(origin string, base http.RoundTripper) (http.RoundTripper, error) {
	if !validHTTPS(origin, true) {
		return nil, errors.New("expected HTTPS database origin")
	}
	if base == nil {
		base = http.DefaultTransport
	}
	return &databaseTransport{s, origin, base}, nil
}

type databaseTransport struct {
	session Session
	origin  string
	base    http.RoundTripper
}

func (t *databaseTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme+"://"+r.URL.Host != t.origin || r.Header.Get("Authorization") != "" || r.URL.User != nil {
		return t.base.RoundTrip(r)
	}
	token, err := t.session.Token(r.Context())
	if err != nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, err
	}
	send := func(value string) (*http.Response, error) {
		request := r.Clone(r.Context())
		request.Header.Set("Authorization", "Bearer "+value)
		return t.base.RoundTrip(request)
	}
	resp, err := send(token)
	if err != nil || resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("X-Antfly-Auth-Error") != "stale_authorization" {
		return resp, err
	}
	// The issuer can share a single pooled connection with the database.
	// Release it before refreshing, but keep a rejected write (or failed
	// refresh) readable. An unexpected large error remains a streaming 401.
	const maxRejection = 8 << 10
	if resp.ContentLength > maxRejection {
		return resp, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRejection+1))
	if err != nil {
		resp.Body.Close()
		return nil, err
	}
	if len(body) > maxRejection {
		resp.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(body), resp.Body), resp.Body}
		return resp, nil
	}
	resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))
	next, err := t.session.Refresh(r.Context(), token)
	if err != nil || (r.Method != "GET" && r.Method != "HEAD") || (r.Body != nil && r.Body != http.NoBody) {
		return resp, nil
	}
	resp.Body.Close()
	return send(next)
}
