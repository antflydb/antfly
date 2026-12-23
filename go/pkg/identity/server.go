package identity

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/crewjam/saml"
	"github.com/go-jose/go-jose/v4"
	"golang.org/x/oauth2"
)

// Config selects exactly one IdP per directory. No credentials in JSON.
type Config struct {
	Issuer, Audience, DirectoryFile, SigningKeyFile string
	OIDCIssuer, ClientID, SAMLMetadataFile          string
}

type login struct {
	expires                                            time.Time
	userCode, browser, nonce, pkce, requestID, subject string
}
type Service struct {
	issuer   Issuer
	dir      *Directory
	mux      *http.ServeMux
	oidc     *oauth2.Config
	verifier *oidc.IDTokenVerifier
	sp       *saml.ServiceProvider
	mu       sync.Mutex
	devices  map[string]*login
}

func New(ctx context.Context, c Config, key Issuer, scimToken, clientSecret string) (*Service, error) {
	base, err := url.Parse(c.Issuer)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.Path != "" || base.RawQuery != "" || base.Fragment != "" || c.Audience == "" || key.Key == nil || (key.Key.N.BitLen() != 2048 && key.Key.N.BitLen() != 3072 && key.Key.N.BitLen() != 4096) || (c.OIDCIssuer == "") == (c.SAMLMetadataFile == "") {
		return nil, errors.New("invalid issuer, audience, key or provider")
	}
	key.URL = c.Issuer
	key.Audience = c.Audience
	s := &Service{issuer: key, mux: http.NewServeMux(), devices: map[string]*login{}}
	realm := "oidc:" + c.OIDCIssuer
	if c.OIDCIssuer != "" {
		if !strings.HasPrefix(c.OIDCIssuer, "https://") || c.ClientID == "" || clientSecret == "" {
			return nil, errors.New("missing OIDC configuration")
		}
		p, err := oidc.NewProvider(ctx, c.OIDCIssuer)
		if err != nil {
			return nil, err
		}
		s.oidc = &oauth2.Config{ClientID: c.ClientID, ClientSecret: clientSecret, Endpoint: p.Endpoint(), RedirectURL: c.Issuer + "/callback", Scopes: []string{"openid"}}
		s.verifier = p.Verifier(&oidc.Config{ClientID: c.ClientID})
		s.mux.HandleFunc("GET /callback", s.callback)
	} else {
		data, err := os.ReadFile(c.SAMLMetadataFile)
		if err != nil {
			return nil, err
		}
		idp, err := ParseSAMLMetadata(data)
		if err != nil || idp.EntityID == "" {
			return nil, errors.New("invalid SAML IdP")
		}
		realm = "saml:" + idp.EntityID
		s.sp = &saml.ServiceProvider{IDPMetadata: idp, MetadataURL: *base.JoinPath("metadata"), AcsURL: *base.JoinPath("acs"), AuthnNameIDFormat: saml.PersistentNameIDFormat}
		s.mux.HandleFunc("GET /metadata", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/samlmetadata+xml")
			_ = xml.NewEncoder(w).Encode(s.sp.Metadata())
		})
		s.mux.HandleFunc("POST /acs", s.callback)
	}
	s.dir, err = OpenDirectory(c.DirectoryFile, realm, scimToken)
	if err != nil {
		return nil, err
	}
	s.mux.Handle("/scim/v2/", s.dir)
	s.mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, r *http.Request) {
		send(w, 200, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{s.issuer.PublicKey()}})
	})
	discovery := func(w http.ResponseWriter, r *http.Request) {
		send(w, 200, map[string]any{"issuer": c.Issuer, "token_endpoint": c.Issuer + "/token", "device_authorization_endpoint": c.Issuer + "/device", "jwks_uri": c.Issuer + "/jwks", "grant_types_supported": []string{deviceGrant}})
	}
	s.mux.HandleFunc("GET /.well-known/oauth-authorization-server", discovery)
	s.mux.HandleFunc("GET /.well-known/openid-configuration", discovery)
	s.mux.HandleFunc("POST /device", s.device)
	s.mux.HandleFunc("GET /activate", s.activate)
	s.mux.HandleFunc("POST /activate", s.activate)
	s.mux.HandleFunc("POST /token", s.token)
	return s, nil
}
func (s *Service) Close() error { return s.dir.Close() }
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Type", "application/json")
	r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
	s.mux.ServeHTTP(w, r)
}

const deviceGrant = "urn:ietf:params:oauth:grant-type:device_code"
const client = "antfly-cli"

func failure(w http.ResponseWriter, code string) { send(w, 400, map[string]string{"error": code}) }
func (s *Service) device(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("client_id") != client {
		failure(w, "invalid_client")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for id, d := range s.devices {
		if !d.expires.After(now) {
			delete(s.devices, id)
		}
	}
	if len(s.devices) >= 1024 {
		failure(w, "temporarily_unavailable")
		return
	}
	id := RandomID()
	d := &login{userCode: RandomID()[:12], expires: now.Add(10 * time.Minute)}
	s.devices[id] = d
	send(w, 200, map[string]any{"device_code": id, "user_code": d.userCode, "verification_uri": s.issuer.URL + "/activate", "expires_in": 600, "interval": 5})
}

const cookieName = "__Host-antfly-device"

func (s *Service) activate(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<h1>Authorize Antfly CLI</h1><p>Enter the code shown by the CLI you started. This grants database access to that device.</p><form method="post"><input name="code" required><button>Sign in and authorize</button></form>`)
		return
	}
	if r.Header.Get("Origin") != s.issuer.URL {
		failure(w, "access_denied")
		return
	}
	code := strings.TrimSpace(r.PostFormValue("code"))
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.devices {
		if code == "" || d.userCode != code || time.Now().After(d.expires) {
			continue
		}
		d.userCode = ""
		d.browser = RandomID()
		d.nonce = RandomID()
		cookie := &http.Cookie{Name: cookieName, Value: RandomID(), HttpOnly: true, Secure: true, Path: "/", MaxAge: 600, SameSite: http.SameSiteLaxMode}
		var target string
		if s.oidc != nil {
			d.pkce = oauth2.GenerateVerifier()
			target = s.oidc.AuthCodeURL(d.browser, oidc.Nonce(d.nonce), oauth2.S256ChallengeOption(d.pkce))
		} else {
			cookie.SameSite = http.SameSiteNoneMode
			dest := s.sp.GetSSOBindingLocation(saml.HTTPRedirectBinding)
			if !strings.HasPrefix(dest, "https://") {
				failure(w, "invalid_provider")
				return
			}
			req, err := s.sp.MakeAuthenticationRequest(dest, saml.HTTPRedirectBinding, saml.HTTPPostBinding)
			if err != nil {
				failure(w, "invalid_request")
				return
			}
			d.requestID = req.ID
			redirect, err := req.Redirect(d.browser, s.sp)
			if err != nil {
				failure(w, "invalid_request")
				return
			}
			target = redirect.String()
		}
		d.browser = browserBinding(d.browser, cookie.Value)
		http.SetCookie(w, cookie)
		http.Redirect(w, r, target, http.StatusSeeOther)
		return
	}
	failure(w, "invalid_code")
}
func browserBinding(state, cookie string) string {
	digest := sha256.Sum256([]byte(state + "." + cookie))
	return base64.RawURLEncoding.EncodeToString(digest[:])
}
func (s *Service) callback(w http.ResponseWriter, r *http.Request) {
	cookie, err := r.Cookie(cookieName)
	if err != nil {
		failure(w, "invalid_request")
		return
	}
	state := r.URL.Query().Get("state")
	if s.sp != nil {
		state = r.PostFormValue("RelayState")
	}
	binding := browserBinding(state, cookie.Value)
	s.mu.Lock()
	var selected *login
	for _, d := range s.devices {
		if d.browser == binding && d.expires.After(time.Now()) {
			selected = d
			d.browser = ""
			break
		}
	}
	s.mu.Unlock()
	if selected == nil {
		failure(w, "invalid_request")
		return
	}
	subject, err := s.subject(r, selected)
	if err != nil || subject == "" {
		failure(w, "access_denied")
		return
	}
	who, ok := s.dir.resolve(subject)
	if !ok {
		failure(w, "access_denied")
		return
	}
	s.mu.Lock()
	selected.subject = subject
	s.mu.Unlock()
	slog.Info("device authorized", "id", who.Subject)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintln(w, "Antfly device authorized. Return to your terminal.")
}
func (s *Service) subject(r *http.Request, d *login) (string, error) {
	if s.sp != nil {
		assertion, err := s.sp.ParseResponse(r, []string{d.requestID})
		if err != nil || assertion.Subject == nil || assertion.Subject.NameID == nil || assertion.Issuer.Value != s.sp.IDPMetadata.EntityID || assertion.Subject.NameID.Format != string(saml.PersistentNameIDFormat) {
			return "", errors.New("invalid SAML assertion")
		}
		return assertion.Subject.NameID.Value, nil
	}
	tok, err := s.oidc.Exchange(r.Context(), r.URL.Query().Get("code"), oauth2.VerifierOption(d.pkce))
	if err != nil {
		return "", err
	}
	raw, _ := tok.Extra("id_token").(string)
	id, err := s.verifier.Verify(r.Context(), raw)
	if err != nil || ValidateLogin(id, d.nonce, s.oidc.ClientID, tok.AccessToken) != nil {
		return "", errors.New("invalid OIDC response")
	}
	return id.Subject, nil
}
func (s *Service) token(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("client_id") != client || r.PostFormValue("grant_type") != deviceGrant {
		failure(w, "invalid_request")
		return
	}
	id := r.PostFormValue("device_code")
	s.mu.Lock()
	d := s.devices[id]
	if d == nil || !d.expires.After(time.Now()) {
		s.mu.Unlock()
		failure(w, "expired_token")
		return
	}
	if d.subject == "" {
		s.mu.Unlock()
		failure(w, "authorization_pending")
		return
	}
	delete(s.devices, id)
	s.mu.Unlock()
	issued := time.Now()
	user, ok := s.dir.resolve(d.subject)
	if !ok {
		failure(w, "access_denied")
		return
	}
	token, err := s.issuer.Issue(user, client, issued)
	if err != nil || len(token) > 4096 {
		failure(w, "access_denied")
		return
	}
	slog.Info("issued database access token", "id", user.Subject)
	send(w, 200, map[string]any{"access_token": token, "token_type": "Bearer", "expires_in": int(Lifetime.Seconds())})
}
