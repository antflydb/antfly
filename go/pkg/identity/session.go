package identity

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"golang.org/x/oauth2"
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

func (s Session) locked(ctx context.Context, run func(string, *savedLogin) error) error {
	path := s.File
	if path == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return err
		}
		path = filepath.Join(dir, "antfly-identity", digest(s.Issuer)+".json")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock := flock.New(path + ".lock")
	ok, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil || !ok {
		return errors.New("could not lock identity session")
	}
	defer lock.Unlock()
	var current savedLogin
	if err := readPrivate(path, &current); errors.Is(err, os.ErrNotExist) {
		return run(path, nil)
	} else if err != nil {
		return err
	}
	if current.Issuer != s.Issuer || current.Token.RefreshToken == "" {
		return errors.New("invalid session file or issuer mismatch")
	}
	return run(path, &current)
}

func usable(t *oauth2.Token) bool {
	return t != nil && t.AccessToken != "" && strings.EqualFold(t.TokenType, "Bearer") && t.Expiry.After(time.Now().Add(30*time.Second))
}

// Authorize runs the browser flow. When save is false the token is one-shot
// and the session file is untouched. Only the access token is returned.
func (s Session) Authorize(ctx context.Context, prompt io.Writer, save bool) (string, error) {
	cfg, h, err := s.config()
	if err != nil {
		return "", err
	}
	if save {
		cfg.Scopes = []string{"offline_access"}
	}
	ctx = context.WithValue(ctx, oauth2.HTTPClient, h)
	code, err := cfg.DeviceAuth(ctx)
	if err != nil || code.VerificationURI != s.Issuer+"/activate" || code.UserCode == "" || strings.ContainsAny(code.UserCode, "\x1b\r\n") {
		return "", errExchange
	}
	fmt.Fprintf(prompt, "Visit %s and enter %s\n", code.VerificationURI, code.UserCode)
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

// DatabaseCredential is non-interactive. Share one Session across pool connections.
// The caller must discard the pool on logout or account changes.
func (s Session) DatabaseCredential(ctx context.Context) (username, password string, sessionEnd time.Time, err error) {
	cfg, h, err := s.config()
	if err != nil {
		return "", "", time.Time{}, err
	}
	err = s.locked(ctx, func(path string, login *savedLogin) error {
		if login == nil {
			return ErrNoSession
		}
		t := &login.Token
		if !usable(t) {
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
		username, password, sessionEnd = "__antfly_oauth__", t.AccessToken, t.Expiry
		return nil
	})
	return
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
