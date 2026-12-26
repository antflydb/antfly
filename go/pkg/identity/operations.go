package identity

import (
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
)

func validHTTPS(raw string, origin bool) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#") && (!origin || u.Path == "")
}

func validateFiles(c Config) error {
	paths := map[string]bool{}
	for _, name := range []string{c.DirectoryFile, c.GrantFile} {
		if name != "" {
			lock, err := filepath.Abs(name + ".lock")
			if err != nil {
				return err
			}
			paths[lock] = true
		}
	}
	for _, raw := range []string{c.DirectoryFile, c.GrantFile, c.SigningKeyFile, c.SAMLMetadataFile, c.AdditionalJWKSFile} {
		if raw == "" {
			continue
		}
		path, err := filepath.Abs(raw)
		if err != nil || paths[path] {
			return errors.New("identity state and key files must be distinct")
		}
		paths[path] = true
	}
	return nil
}

type publishingIssuer struct {
	TokenIssuer
	extra []jose.JSONWebKey
}

func (i publishingIssuer) Keys() jose.JSONWebKeySet {
	keys := i.TokenIssuer.Keys()
	keys.Keys = append(keys.Keys[:len(keys.Keys):len(keys.Keys)], i.extra...)
	return keys
}

// During rotation prepublish the next public key, then retain the previous
// one until all outstanding access tokens have expired.
func withAdditionalKeys(a *Adapters, path string) error {
	if path == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1<<17+1))
	var set jose.JSONWebKeySet
	invalid := errors.New("invalid additional public signing keys")
	if err != nil || len(data) > 1<<17 || json.Unmarshal(data, &set) != nil || len(set.Keys) == 0 {
		return invalid
	}
	issuer := publishingIssuer{a.Tokens, set.Keys}
	all := issuer.Keys()
	seen := map[string]bool{}
	for _, k := range all.Keys {
		key, ok := k.Key.(*rsa.PublicKey)
		if !ok || !k.Valid() || key.E != 65537 || k.KeyID == "" || seen[k.KeyID] || k.Use != "sig" || k.Algorithm != "RS256" {
			return invalid
		}
		switch key.N.BitLen() {
		case 2048, 3072, 4096:
		default:
			return invalid
		}
		seen[k.KeyID] = true
	}
	b, err := json.Marshal(all)
	if err != nil || len(b) > 1<<17 || len(seen) > 256 {
		return invalid
	}
	a.Tokens = issuer
	return nil
}

type traffic struct {
	mu     sync.Mutex
	limit  int
	routes map[string]*counts
}
type counts struct {
	reset                       time.Time
	attempts                    int
	successful, denied, limited uint64
}

func route(path string) string {
	switch path {
	case "/activate", "/device", "/token", "/revoke", "/jwks":
		return path[1:]
	case "/callback", "/acs":
		return "callback"
	}
	if strings.HasPrefix(path, "/scim/v2/") {
		return "scim"
	}
	return "other"
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (w *recorder) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }

func (s *Service) serveMeasured(w http.ResponseWriter, r *http.Request) {
	name := route(r.URL.Path)
	t := &s.traffic
	t.mu.Lock()
	if t.routes == nil {
		t.routes = map[string]*counts{}
	}
	c := t.routes[name]
	if c == nil {
		c = &counts{}
		t.routes[name] = c
	}
	now := time.Now()
	if !now.Before(c.reset) {
		c.attempts = 0
		c.reset = now.Add(time.Minute)
	}
	if c.attempts >= t.limit {
		c.limited++
		first := c.attempts == t.limit
		c.attempts++
		retry := int(c.reset.Sub(now).Seconds()) + 1
		t.mu.Unlock()
		if first {
			s.audit.Warn("identity request limit reached", "route", name)
		}
		w.Header().Set("Retry-After", fmt.Sprint(retry))
		send(w, 429, map[string]string{"error": "temporarily_unavailable"})
		return
	}
	c.attempts++
	t.mu.Unlock()
	rec := &recorder{w, 200}
	s.mux.ServeHTTP(rec, r)
	t.mu.Lock()
	if rec.status >= 400 {
		c.denied++
	} else {
		c.successful++
	}
	t.mu.Unlock()
	if rec.status >= 400 {
		s.audit.Info("identity request declined", "route", name, "status", rec.status)
	}
}

// MetricsHandler belongs on a separate, private listener.
func (s *Service) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		var out strings.Builder
		out.WriteString("# TYPE antfly_identity_requests_total counter\n")
		t := &s.traffic
		t.mu.Lock()
		for name, c := range t.routes {
			for outcome, v := range map[string]uint64{"success": c.successful, "declined": c.denied, "limited": c.limited} {
				fmt.Fprintf(&out, "antfly_identity_requests_total{route=%q,outcome=%q} %d\n", name, outcome, v)
			}
		}
		t.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		io.WriteString(w, out.String())
	})
}
