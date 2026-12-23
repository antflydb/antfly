package identity

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/crewjam/saml"

	"golang.org/x/oauth2"
)

// Config selects exactly one IdP per directory. No credentials in JSON.
type Config struct {
	Assignments                                     Assignments
	Issuer, Audience, DirectoryFile, SigningKeyFile string
	OIDCIssuer, ClientID, SAMLMetadataFile          string
}

type Service struct {
	url         string
	issuer      TokenIssuer
	dir         DirectoryBackend
	sessions    Sessions
	audit       *slog.Logger
	assignments Assignments
	mux         *http.ServeMux
	oidc        *oauth2.Config
	verifier    *oidc.IDTokenVerifier
	sp          *saml.ServiceProvider
}

func New(ctx context.Context, c Config, key Issuer, scimToken, clientSecret string) (*Service, error) {
	if key.Key == nil || (key.Key.N.BitLen() != 2048 && key.Key.N.BitLen() != 3072 && key.Key.N.BitLen() != 4096) {
		return nil, errors.New("invalid RSA signing key")
	}
	key.URL = c.Issuer
	key.Audience = c.Audience
	return NewWithAdapters(ctx, c, Adapters{Tokens: key}, scimToken, clientSecret)
}

func NewWithAdapters(ctx context.Context, c Config, adapters Adapters, scimToken, clientSecret string) (*Service, error) {
	base, err := url.Parse(c.Issuer)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.Path != "" || base.RawQuery != "" || base.Fragment != "" || c.Audience == "" || adapters.Tokens == nil || (len(c.Assignments.SSO) > 0 && c.Assignments.GroupClaim == "") || (c.OIDCIssuer == "") == (c.SAMLMetadataFile == "") {
		return nil, errors.New("invalid issuer, audience, key or provider")
	}
	if adapters.Sessions == nil {
		adapters.Sessions = &memorySessions{}
	}
	if adapters.Audit == nil {
		adapters.Audit = slog.Default()
	}
	s := &Service{url: c.Issuer, issuer: adapters.Tokens, mux: http.NewServeMux(), sessions: adapters.Sessions, audit: adapters.Audit, assignments: c.Assignments}
	realm := "oidc:" + c.OIDCIssuer
	if c.OIDCIssuer != "" {
		if !strings.HasPrefix(c.OIDCIssuer, "https://") || c.ClientID == "" || clientSecret == "" {
			return nil, errors.New("missing OIDC configuration")
		}
		p, err := oidc.NewProvider(ctx, c.OIDCIssuer)
		if err != nil {
			return nil, err
		}
		for _, endpoint := range []string{p.Endpoint().TokenURL, p.Endpoint().AuthURL} {
			parsed, err := url.Parse(endpoint)
			if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil {
				return nil, errors.New("OIDC endpoints require HTTPS")
			}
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
	if adapters.OpenDirectory != nil {
		s.dir, err = adapters.OpenDirectory(realm)
	} else {
		var dir *Directory
		dir, err = OpenDirectory(c.DirectoryFile, realm, scimToken)
		if err == nil {
			dir.audit = s.audit
			s.dir = dir
		}
	}
	if err == nil && s.dir == nil {
		return nil, errors.New("missing directory")
	}
	if err != nil {
		return nil, err
	}
	s.mux.Handle("/scim/v2/", s.dir)
	s.mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, r *http.Request) {
		keys := s.issuer.Keys()
		for _, key := range keys.Keys {
			if !key.IsPublic() {
				http.Error(w, "unavailable", 503)
				return
			}
		}
		send(w, 200, keys)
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
	now := time.Now()
	id := RandomID()
	code := RandomID()[:12]
	added := false
	err := s.sessions.Update(r.Context(), func(devices map[string]*Device) {
		for id, d := range devices {
			if !d.Expires.After(now) {
				delete(devices, id)
			}
		}
		if len(devices) < 1024 {
			devices[id] = &Device{UserCode: code, Expires: now.Add(10 * time.Minute)}
			added = true
		}
	})
	if err != nil || !added {
		failure(w, "temporarily_unavailable")
		return
	}
	send(w, 200, map[string]any{"device_code": id, "user_code": code, "verification_uri": s.url + "/activate", "expires_in": 600, "interval": 5})
}

const cookieName = "__Host-antfly-device"

func (s *Service) activate(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<h1>Authorize Antfly CLI</h1><p>Enter the code shown by the CLI you started. This grants database access to that device.</p><form method="post"><input name="code" required><button>Sign in and authorize</button></form>`)
		return
	}
	if r.Header.Get("Origin") != s.url {
		failure(w, "access_denied")
		return
	}
	code := strings.TrimSpace(r.PostFormValue("code"))
	var target string
	cookie := &http.Cookie{Name: cookieName, Value: RandomID(), HttpOnly: true, Secure: true, Path: "/", MaxAge: 600, SameSite: http.SameSiteLaxMode}
	err := s.sessions.Update(r.Context(), func(devices map[string]*Device) {
		for _, d := range devices {
			if code == "" || d.UserCode != code || !d.Expires.After(time.Now()) {
				continue
			}
			d.UserCode = ""
			state := RandomID()
			d.Nonce = RandomID()
			if s.oidc != nil {
				d.PKCE = oauth2.GenerateVerifier()
				target = s.oidc.AuthCodeURL(state, oidc.Nonce(d.Nonce), oauth2.S256ChallengeOption(d.PKCE))
			} else {
				cookie.SameSite = http.SameSiteNoneMode
				dest := s.sp.GetSSOBindingLocation(saml.HTTPRedirectBinding)
				if !strings.HasPrefix(dest, "https://") {
					return
				}
				req, err := s.sp.MakeAuthenticationRequest(dest, saml.HTTPRedirectBinding, saml.HTTPPostBinding)
				if err != nil {
					return
				}
				d.RequestID = req.ID
				redirect, err := req.Redirect(state, s.sp)
				if err != nil {
					return
				}
				target = redirect.String()
			}
			d.Browser = browserBinding(state, cookie.Value)
			return
		}
	})
	if err != nil || target == "" {
		failure(w, "invalid_code")
		return
	}
	http.SetCookie(w, cookie)
	http.Redirect(w, r, target, http.StatusSeeOther)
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
	var key string
	var selected Device
	err = s.sessions.Update(r.Context(), func(devices map[string]*Device) {
		for id, d := range devices {
			if d.Browser == binding && d.Expires.After(time.Now()) {
				selected = *d
				d.Browser = ""
				key = id
				return
			}
		}
	})
	if err != nil || key == "" {
		failure(w, "invalid_request")
		return
	}
	subject, err := s.subject(r, &selected)
	if err != nil || subject == "" {
		failure(w, "access_denied")
		return
	}
	selected.Subject = subject
	who, version, ok := s.resolve(r.Context(), selected)
	if !ok {
		failure(w, "access_denied")
		return
	}
	approved := false
	err = s.sessions.Update(r.Context(), func(devices map[string]*Device) {
		d := devices[key]
		if d != nil && d.Subject == "" && d.Nonce == selected.Nonce && d.Expires.After(time.Now()) {
			d.Subject, d.UserID, d.Version = subject, who.Subject, version
			d.SSO = selected.SSO
			approved = true
		}
	})
	if err != nil || !approved {
		failure(w, "access_denied")
		return
	}
	s.audit.Info("device authorized", "id", who.Subject)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintln(w, "Antfly device authorized. Return to your terminal.")
}
func (s *Service) subject(r *http.Request, d *Device) (string, error) {
	if s.sp != nil {
		assertion, err := s.sp.ParseResponse(r, []string{d.RequestID})
		if err != nil || assertion.Subject == nil || assertion.Subject.NameID == nil || assertion.Issuer.Value != s.sp.IDPMetadata.EntityID || assertion.Subject.NameID.Format != string(saml.PersistentNameIDFormat) {
			return "", errors.New("invalid SAML assertion")
		}
		if attr := s.assignments.GroupClaim; attr != "" {
			for _, statement := range assertion.AttributeStatements {
				for _, a := range statement.Attributes {
					if a.Name == attr {
						for _, v := range a.Values {
							if s.assignments.SSO[v.Value] != "" {
								d.SSO = append(d.SSO, v.Value)
							}
						}
					}
				}
			}
		}
		return assertion.Subject.NameID.Value, nil
	}
	tok, err := s.oidc.Exchange(r.Context(), r.URL.Query().Get("code"), oauth2.VerifierOption(d.PKCE))
	if err != nil {
		return "", err
	}
	raw, _ := tok.Extra("id_token").(string)
	id, err := s.verifier.Verify(r.Context(), raw)
	if err != nil || ValidateLogin(id, d.Nonce, s.oidc.ClientID, tok.AccessToken) != nil {
		return "", errors.New("invalid OIDC response")
	}
	if attr := s.assignments.GroupClaim; attr != "" {
		var claims map[string]json.RawMessage
		if err := id.Claims(&claims); err != nil {
			return "", err
		}
		if raw, ok := claims[attr]; ok {
			if err := json.Unmarshal(raw, &d.SSO); err != nil {
				return "", err
			}
		}
	}
	return id.Subject, nil
}
func (s *Service) token(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("client_id") != client || r.PostFormValue("grant_type") != deviceGrant {
		failure(w, "invalid_request")
		return
	}
	id := r.PostFormValue("device_code")
	var d Device
	reason := "expired_token"
	err := s.sessions.Update(r.Context(), func(devices map[string]*Device) {
		current := devices[id]
		if current == nil || !current.Expires.After(time.Now()) {
			return
		}
		if current.Subject == "" {
			reason = "authorization_pending"
			return
		}
		d = *current
		delete(devices, id)
		reason = ""
	})
	if err != nil {
		failure(w, "temporarily_unavailable")
		return
	}
	if reason != "" {
		failure(w, reason)
		return
	}
	issued := time.Now()
	user, _, ok := s.resolve(r.Context(), d)
	if !ok {
		failure(w, "access_denied")
		return
	}
	token, err := s.issuer.Issue(user, client, issued)
	if err != nil || len(token) > 4096 {
		failure(w, "access_denied")
		return
	}
	s.audit.Info("issued database access token", "id", user.Subject)
	send(w, 200, map[string]any{"access_token": token, "token_type": "Bearer", "expires_in": int(Lifetime.Seconds())})
}
