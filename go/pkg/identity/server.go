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
	Native                                          *NativeConfig
	GrantFile, AdditionalJWKSFile                   string
	RequestsPerMinute                               int
	Assignments                                     Assignments
	Issuer, Audience, DirectoryFile, SigningKeyFile string
	OIDCIssuer, ClientID, SAMLMetadataFile          string
}

type Service struct {
	credentials  CredentialStore
	closeStore   func() error
	traffic      traffic
	url          string
	issuer       TokenIssuer
	dir          DirectoryLookup
	audit        *slog.Logger
	assignments  Assignments
	mux          *http.ServeMux
	oidc         *oauth2.Config
	providerHTTP *http.Client
	verifier     *oidc.IDTokenVerifier
	sp           *saml.ServiceProvider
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
	if err != nil || !validHTTPS(c.Issuer, true) || strings.TrimSpace(c.Audience) == "" || adapters.Tokens == nil ||
		(len(c.Assignments.SSO) > 0 && c.Assignments.GroupClaim == "") || (c.OIDCIssuer == "") == (c.SAMLMetadataFile == "") {
		return nil, errors.New("invalid issuer, audience, key or provider")
	}
	if c.RequestsPerMinute < 0 || c.RequestsPerMinute > 1000000 {
		return nil, errors.New("invalid rate limit")
	}
	if c.Native != nil {
		if adapters.OpenStorage != nil || c.Native.ServiceToken == scimToken {
			return nil, errors.New("native storage requires a dedicated service credential and exclusive backend")
		}
		adapters.OpenStorage = c.Native.Open
	}
	if adapters.OpenStorage != nil && (adapters.OpenDirectory != nil || adapters.Sessions != nil || c.DirectoryFile != "" || c.GrantFile != "") {
		return nil, errors.New("shared storage cannot be combined with file or partial adapters")
	}
	if adapters.OpenDirectory == nil && len(scimToken) < 32 {
		return nil, errors.New("missing SCIM credential")
	}
	if c.GrantFile == "" && c.DirectoryFile != "" {
		c.GrantFile = c.DirectoryFile + ".grants"
	}
	if adapters.OpenStorage == nil && c.GrantFile == "" {
		return nil, errors.New("a distinct grant file is required")
	}
	if err := validateFiles(c); err != nil {
		return nil, err
	}
	if err := withAdditionalKeys(&adapters, c.AdditionalJWKSFile); err != nil {
		return nil, err
	}
	if adapters.Audit == nil {
		adapters.Audit = slog.Default()
	}
	s := &Service{url: c.Issuer, issuer: adapters.Tokens, mux: http.NewServeMux(), audit: adapters.Audit, assignments: c.Assignments}
	realm := "oidc:" + c.OIDCIssuer
	if c.OIDCIssuer != "" {
		if !validHTTPS(c.OIDCIssuer, false) || c.ClientID == "" || clientSecret == "" {
			return nil, errors.New("missing OIDC configuration")
		}
		// Browser callbacks have a new request context. Preserve the provider
		// transport (including custom trust roots) without retaining startup
		// cancellation. JWKS refresh can outlive its triggering request.
		client, _ := ctx.Value(oauth2.HTTPClient).(*http.Client)
		if client == nil {
			client = http.DefaultClient
		}
		provider := *client
		if provider.Timeout <= 0 || provider.Timeout > 20*time.Second {
			provider.Timeout = 20 * time.Second
		}
		s.providerHTTP = &provider
		p, err := oidc.NewProvider(oidc.ClientContext(ctx, s.providerHTTP), c.OIDCIssuer)
		if err != nil {
			return nil, err
		}
		var metadata struct {
			Keys string `json:"jwks_uri"`
		}
		if p.Claims(&metadata) != nil {
			return nil, errors.New("invalid provider metadata")
		}
		for _, endpoint := range []string{p.Endpoint().TokenURL, p.Endpoint().AuthURL, metadata.Keys} {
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
		if !validHTTPS(s.sp.GetSSOBindingLocation(saml.HTTPRedirectBinding), false) {
			return nil, errors.New("SAML requires an HTTPS redirect endpoint")
		}
		s.mux.HandleFunc("GET /metadata", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/samlmetadata+xml")
			_ = xml.NewEncoder(w).Encode(s.sp.Metadata())
		})
		s.mux.HandleFunc("POST /acs", s.callback)
	}
	scope := StorageScope{Issuer: c.Issuer, Audience: c.Audience, Realm: realm, ClientID: c.ClientID}
	var scim http.Handler
	if adapters.OpenStorage != nil || (adapters.OpenDirectory == nil && adapters.Sessions == nil) {
		var store Storage
		if adapters.OpenStorage != nil {
			store, err = adapters.OpenStorage(ctx, scope)
		} else {
			var files *FileStorage
			files, err = OpenFileStorage(scope, c.DirectoryFile, c.GrantFile, scimToken)
			if err == nil {
				store = files
			}
		}
		if err != nil {
			return nil, err
		}
		if store == nil {
			return nil, errors.New("missing identity storage")
		}
		s.dir, s.credentials, s.closeStore = store, store, store.Close
		scim = scimHandler{store, sha256.Sum256([]byte(scimToken)), s.audit}
	} else {
		// Compatibility for applications embedding the original partial
		// adapters. They retain the exclusive file-backed grant ledger.
		var directory DirectoryBackend
		if adapters.OpenDirectory != nil {
			directory, err = adapters.OpenDirectory(realm)
		} else {
			var dir *Directory
			dir, err = OpenDirectory(c.DirectoryFile, realm, scimToken)
			if err == nil {
				dir.audit = s.audit
				directory = dir
			}
		}
		if err != nil {
			return nil, err
		}
		if directory == nil {
			return nil, errors.New("missing directory")
		}
		grants, err := openGrants(c.GrantFile, scope.binding())
		if err != nil {
			_ = directory.Close()
			return nil, err
		}
		if adapters.Sessions == nil {
			adapters.Sessions = &memorySessions{}
		}
		s.dir, scim = directory, directory
		local := &localCredentials{grantStore: grants, sessions: adapters.Sessions}
		s.credentials = local
		s.closeStore = func() error { return errors.Join(local.close(), directory.Close()) }
	}
	s.traffic.limit = c.RequestsPerMinute
	if s.traffic.limit == 0 {
		s.traffic.limit = 1800
	}
	s.mux.Handle("/scim/v2/", scim)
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
		send(w, 200, map[string]any{"issuer": c.Issuer, "token_endpoint": c.Issuer + "/token", "device_authorization_endpoint": c.Issuer + "/device", "jwks_uri": c.Issuer + "/jwks", "grant_types_supported": []string{deviceGrant, "refresh_token"}, "scopes_supported": []string{"openid", "offline_access"}, "revocation_endpoint": c.Issuer + "/revoke"})
	}
	s.mux.HandleFunc("GET /.well-known/oauth-authorization-server", discovery)
	s.mux.HandleFunc("GET /.well-known/openid-configuration", discovery)
	s.mux.HandleFunc("POST /device", s.device)
	s.mux.HandleFunc("GET /activate", s.activate)
	s.mux.HandleFunc("POST /activate", s.activate)
	s.mux.HandleFunc("POST /token", s.token)
	s.mux.HandleFunc("POST /revoke", s.revoke)
	return s, nil
}
func (s *Service) Close() error { return s.closeStore() }
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Type", "application/json")
	r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
	s.serveMeasured(w, r)
}

const deviceGrant = "urn:ietf:params:oauth:grant-type:device_code"
const client = "antfly-cli"
const deviceLifetime = 10 * time.Minute
const defaultPollSeconds = 5

type deviceChallenge struct {
	DeviceCode      string `json:"device_code"`
	UserCode        string `json:"user_code"`
	VerificationURI string `json:"verification_uri"`
	ExpiresIn       int64  `json:"expires_in"`
	Interval        int64  `json:"interval"`
}

func failure(w http.ResponseWriter, code string) { send(w, 400, map[string]string{"error": code}) }
func (s *Service) device(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("client_id") != client {
		failure(w, "invalid_client")
		return
	}
	offline := false
	for _, scope := range strings.Fields(r.PostFormValue("scope")) {
		switch scope {
		case "openid":
		case "offline_access":
			offline = true
		default:
			failure(w, "invalid_scope")
			return
		}
	}
	now := time.Now()
	id := RandomID()
	code := RandomID()[:12]
	if err := s.credentials.CreateDevice(r.Context(), digest(id), digest(code), offline, now.Add(deviceLifetime)); err != nil {
		failure(w, "temporarily_unavailable")
		return
	}
	send(w, 200, deviceChallenge{DeviceCode: id, UserCode: code, VerificationURI: s.url + "/activate",
		ExpiresIn: int64(deviceLifetime / time.Second), Interval: defaultPollSeconds})
}

const cookieName = "__Host-antfly-device"

func (s *Service) activate(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<h1>Authorize Antfly CLI</h1><p>Enter the code shown by the CLI you started. This grants database access to that device for up to eight hours.</p><form method="post"><input name="code" required><button>Sign in and authorize</button></form>`)
		return
	}
	if r.Header.Get("Origin") != s.url {
		failure(w, "access_denied")
		return
	}
	code := strings.TrimSpace(r.PostFormValue("code"))
	var target string
	cookie := &http.Cookie{Name: cookieName, Value: RandomID(), HttpOnly: true, Secure: true, Path: "/", MaxAge: int(deviceLifetime / time.Second), SameSite: http.SameSiteLaxMode}
	state := RandomID()
	challenge := BrowserChallenge{Browser: browserBinding(state, cookie.Value), Nonce: RandomID()}
	if s.oidc != nil {
		challenge.PKCE = oauth2.GenerateVerifier()
		target = s.oidc.AuthCodeURL(state, oidc.Nonce(challenge.Nonce), oauth2.S256ChallengeOption(challenge.PKCE))
	} else {
		cookie.SameSite = http.SameSiteNoneMode
		dest := s.sp.GetSSOBindingLocation(saml.HTTPRedirectBinding)
		req, err := s.sp.MakeAuthenticationRequest(dest, saml.HTTPRedirectBinding, saml.HTTPPostBinding)
		if err != nil || !strings.HasPrefix(dest, "https://") {
			failure(w, "invalid_code")
			return
		}
		challenge.RequestID = req.ID
		redirect, err := req.Redirect(state, s.sp)
		if err != nil {
			failure(w, "invalid_code")
			return
		}
		target = redirect.String()
	}
	if code == "" || s.credentials.BindBrowser(r.Context(), digest(code), challenge) != nil {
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
	// Bound the whole exchange, including the oauth2 client's auth-style
	// fallback, verifier and storage, inside the server's write timeout.
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	r = r.WithContext(ctx)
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
	key, selected, err := s.credentials.ClaimBrowser(r.Context(), binding)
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
	selected.SSO = s.assignments.selectedGroups(selected.SSO)
	who, version, ok := s.resolve(r.Context(), selected)
	if !ok {
		failure(w, "access_denied")
		return
	}
	selected.UserID, selected.Version = who.Subject, version
	if err = s.credentials.ApproveDevice(r.Context(), key, selected); err != nil {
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
		if assertion.Conditions == nil || assertion.ID == "" || s.credentials.ConsumeAssertion(r.Context(), digest("saml\x00"+assertion.ID), assertion.Conditions.NotOnOrAfter.Add(saml.MaxClockSkew)) != nil {
			return "", ErrInvalidGrant
		}
		if attr := s.assignments.GroupClaim; attr != "" {
			for _, statement := range assertion.AttributeStatements {
				for _, a := range statement.Attributes {
					if a.Name == attr {
						for _, v := range a.Values {
							d.SSO = append(d.SSO, v.Value)
						}
					}
				}
			}
		}
		return assertion.Subject.NameID.Value, nil
	}
	ctx := oidc.ClientContext(r.Context(), s.providerHTTP)
	tok, err := s.oidc.Exchange(ctx, r.URL.Query().Get("code"), oauth2.VerifierOption(d.PKCE))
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
	if err := s.credentials.ConsumeAssertion(r.Context(), digest("oidc\x00"+raw), id.Expiry); err != nil {
		return "", err
	}
	return id.Subject, nil
}
func (s *Service) token(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("client_id") != client {
		failure(w, "invalid_client")
		return
	}
	if r.PostFormValue("grant_type") == "refresh_token" {
		s.refresh(w, r)
		return
	}
	if r.PostFormValue("grant_type") != deviceGrant {
		failure(w, "invalid_request")
		return
	}
	next := RandomID()
	key := digest(r.PostFormValue("device_code"))
	var d Device
	var err error
	var token preparedAccess
	store, checked := s.credentials.(CheckedDeviceStore)
	if checked {
		d, err = store.RedeemDeviceChecked(r.Context(), key, digest(next), time.Now(), func(ctx context.Context, device Device) (Identity, error) {
			var prepareErr error
			token, prepareErr = s.prepareToken(ctx, device, false)
			return token.user, prepareErr
		})
	} else {
		d, err = s.credentials.RedeemDevice(r.Context(), key, digest(next), time.Now())
	}
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidGrant):
			failure(w, "expired_token")
		case errors.Is(err, ErrDeviceDenied):
			failure(w, "access_denied")
		case errors.Is(err, ErrPending):
			failure(w, "authorization_pending")
		case errors.Is(err, ErrSlowDown):
			failure(w, "slow_down")
		default:
			failure(w, "temporarily_unavailable")
		}
		return
	}
	if !d.Offline {
		next = ""
	}
	if checked {
		s.sendToken(w, r, token, next, false)
		return
	}
	s.issue(w, r, d, next, false)
}

func (s *Service) refresh(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("scope") != "" {
		failure(w, "invalid_scope")
		return
	}
	next := RandomID()
	key := digest(r.PostFormValue("refresh_token"))
	var d Device
	var err error
	var token preparedAccess
	store, checked := s.credentials.(CheckedRefreshStore)
	if checked {
		err = store.RotateRefreshChecked(r.Context(), key, digest(next), time.Now(), func(ctx context.Context, device Device) (Identity, error) {
			var prepareErr error
			token, prepareErr = s.prepareToken(ctx, device, true)
			return token.user, prepareErr
		})
	} else {
		d, err = s.credentials.RotateRefresh(r.Context(), key, digest(next), time.Now())
	}
	if err != nil {
		if errors.Is(err, ErrReplay) {
			s.audit.Warn("refresh replay revoked login")
		}
		if !errors.Is(err, ErrReplay) && !errors.Is(err, ErrInvalidGrant) {
			failure(w, "temporarily_unavailable")
			return
		}
		failure(w, "invalid_grant")
		return
	}
	if checked {
		s.sendToken(w, r, token, next, true)
		return
	}
	s.issue(w, r, d, next, true)
}

func (s *Service) revokeUnsent(ctx context.Context, next string) {
	if next == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = s.credentials.RevokeRefresh(ctx, digest(next), time.Now())
}

func (s *Service) issue(w http.ResponseWriter, r *http.Request, d Device, next string, refreshing bool) {
	token, err := s.prepareToken(r.Context(), d, refreshing)
	if err != nil {
		defer s.revokeUnsent(r.Context(), next)
		switch {
		case err != ErrInvalidGrant:
			failure(w, "temporarily_unavailable")
		case refreshing:
			failure(w, "invalid_grant")
		default:
			failure(w, "access_denied")
		}
		return
	}
	s.sendToken(w, r, token, next, refreshing)
}

type preparedAccess struct {
	user    Identity
	value   string
	expires time.Time
}

func (s *Service) prepareToken(ctx context.Context, d Device, refreshing bool) (preparedAccess, error) {
	user, _, err := s.resolveChecked(ctx, d)
	if err != nil {
		return preparedAccess{}, err
	}
	issued := time.Now()
	if d.Subject == "" || d.UserID == "" || !issued.Before(d.Expires) || (refreshing && issued.Add(Lifetime).After(d.Expires)) {
		return preparedAccess{}, ErrInvalidGrant
	}
	token, err := s.issuer.Issue(user, client, issued)
	// The signed exp claim has whole-second precision. Signing and the
	// credential commit both consume part of that lifetime.
	expires := issued.Add(Lifetime).Truncate(time.Second)
	if err != nil || token == "" || len(token) > MaxAccessTokenBytes || time.Until(expires) < time.Second {
		return preparedAccess{}, ErrUnavailable
	}
	return preparedAccess{user: user, value: token, expires: expires}, nil
}

func (s *Service) sendToken(w http.ResponseWriter, r *http.Request, token preparedAccess, next string, refreshing bool) {
	// Audit can block as well. Sample the remaining time at delivery.
	s.audit.Info("issued database access token", "id", token.user.Subject, "refresh", refreshing)
	seconds := time.Until(token.expires) / time.Second
	if seconds < 1 {
		defer s.revokeUnsent(r.Context(), next)
		failure(w, "temporarily_unavailable")
		return
	}
	reply := map[string]any{"access_token": token.value, "token_type": "Bearer", "expires_in": int(seconds)}
	if next != "" {
		reply["refresh_token"] = next
	}
	send(w, 200, reply)
}

func (s *Service) revoke(w http.ResponseWriter, r *http.Request) {
	if r.PostFormValue("client_id") != client || r.PostFormValue("token") == "" {
		failure(w, "invalid_request")
		return
	}
	err := s.credentials.RevokeRefresh(r.Context(), digest(r.PostFormValue("token")), time.Now())
	if err != nil && !errors.Is(err, ErrInvalidGrant) {
		http.Error(w, "unavailable", 503)
		return
	}
	if err == nil {
		s.audit.Info("revoked device login")
	}
	w.WriteHeader(http.StatusOK)
}
