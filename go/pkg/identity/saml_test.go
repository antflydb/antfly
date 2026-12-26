package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/xml"
	"errors"
	"math/big"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crewjam/saml"
)

func TestSAMLDeviceAssertion(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse("https://test.example/metadata")
	sso, _ := url.Parse("https://test.example/sso")
	idp := saml.IdentityProvider{Key: key, Certificate: cert, MetadataURL: *u, SSOURL: *sso}
	data, err := xml.Marshal(idp.Metadata())
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "idp.xml")
	if err = os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	secret := RandomID()
	issuerKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	origin := os.Getenv("ANTFLY_TEST_ISSUER")
	if origin == "" {
		origin = "https://id.example"
	}
	cfg := Config{Issuer: origin, Audience: "antfly", SAMLMetadataFile: file, DirectoryFile: file + ".directory"}
	var s, peer *Service
	if endpoint := os.Getenv("ANTFLY_TEST_NATIVE_ORIGIN"); endpoint != "" {
		// Production requires TLS. Terminate it in the test process in front
		// of the isolated native loopback listener.
		target, err := url.Parse(endpoint)
		if err != nil || target.Scheme != "http" || target.Hostname() != "127.0.0.1" {
			t.Fatal("expected loopback fixture")
		}
		tls := httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(target))
		defer tls.Close()
		native := NativeConfig{Origin: tls.URL, Directory: os.Getenv("ANTFLY_TEST_DIRECTORY"), ServiceToken: os.Getenv("ANTFLY_TEST_SERVICE"), EncryptionKey: digest(RandomID())}
		cfg.DirectoryFile = ""
		open := func() *Service {
			srv, err := NewWithAdapters(t.Context(), cfg, Adapters{Tokens: Issuer{Key: issuerKey, URL: origin, Audience: "antfly"}, OpenStorage: func(ctx context.Context, scope StorageScope) (Storage, error) {
				return native.open(ctx, scope, tls.Client().Transport)
			}}, secret, "")
			if err != nil {
				t.Fatal("open replica", err)
			}
			return srv
		}
		s, peer = open(), open()
		defer peer.Close()
	} else {
		s, err = New(t.Context(), cfg, Issuer{Key: issuerKey}, secret, "")
		if err != nil {
			t.Fatal(err)
		}
		peer = s
	}
	defer s.Close()
	post := func(path string, values url.Values, output any) {
		t.Helper()
		r := httptest.NewRequest("POST", path, strings.NewReader(values.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), output) != nil {
			t.Fatalf("%s returned %d", path, w.Code)
		}
	}
	var device struct {
		Code     string `json:"device_code"`
		UserCode string `json:"user_code"`
	}
	post("/device", url.Values{"client_id": {client}, "scope": {"offline_access"}}, &device)
	var d *Device
	if files, ok := s.credentials.(*FileStorage); ok {
		d = files.sessions.(*memorySessions).items[digest(device.Code)]
	}
	r := httptest.NewRequest("POST", "/activate", strings.NewReader("code="+device.UserCode))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", s.url)
	w := httptest.NewRecorder()
	peer.ServeHTTP(w, r)
	if w.Code != 303 {
		t.Fatal(w.Code, w.Body)
	}
	req, err := saml.NewIdpAuthnRequest(&idp, httptest.NewRequest("GET", w.Header().Get("Location"), nil))
	if err != nil {
		t.Fatal(err)
	}
	if err = xml.Unmarshal(req.RequestBuffer, &req.Request); err != nil {
		t.Fatal(err)
	}
	req.ServiceProviderMetadata = s.sp.Metadata()
	req.SPSSODescriptor = &req.ServiceProviderMetadata.SPSSODescriptors[0]
	req.ACSEndpoint = &req.SPSSODescriptor.AssertionConsumerServices[0]
	session := saml.Session{NameID: "persistent-123", NameIDFormat: string(saml.PersistentNameIDFormat), CreateTime: now, ExpireTime: now.Add(time.Minute)}
	if err = (saml.DefaultAssertionMaker{}).MakeAssertion(req, &session); err != nil {
		t.Fatal(err)
	}
	form, err := req.PostBinding()
	if err != nil {
		t.Fatal(err)
	}
	provision := func(path, body string) Resource {
		t.Helper()
		r := httptest.NewRequest("POST", "/scim/v2/"+path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+secret)
		w := httptest.NewRecorder()
		peer.ServeHTTP(w, r)
		var res Resource
		if w.Code != 201 || json.Unmarshal(w.Body.Bytes(), &res) != nil {
			t.Fatalf("SCIM %s returned %d", path, w.Code)
		}
		return res
	}
	// Exercise both issuers against the same native directory.
	var burst sync.WaitGroup
	start := make(chan struct{})
	for i := range 12 {
		burst.Go(func() {
			subject := RandomID()
			if i < 2 {
				subject = "dept" + strings.Repeat(" ", i+1) + "A"
			}
			body, _ := json.Marshal(Resource{Name: RandomID(), External: subject})
			r := httptest.NewRequest("POST", "/scim/v2/Users", strings.NewReader(string(body)))
			r.Header.Set("Authorization", "Bearer "+secret)
			w := httptest.NewRecorder()
			<-start
			[]*Service{s, peer}[i%2].ServeHTTP(w, r)
			if w.Code != 201 {
				t.Errorf("concurrent SCIM create returned %d", w.Code)
			}
		})
	}
	close(start)
	burst.Wait()
	filter := url.QueryEscape(`externalId eq "dept  A"`)
	list := httptest.NewRequest("GET", "/scim/v2/Users?filter="+filter, nil)
	list.Header.Set("Authorization", "Bearer "+secret)
	matches := httptest.NewRecorder()
	s.ServeHTTP(matches, list)
	var page struct{ Resources []Resource }
	if matches.Code != 200 || json.Unmarshal(matches.Body.Bytes(), &page) != nil || len(page.Resources) != 1 || page.Resources[0].External != "dept  A" {
		t.Fatal("quoted external ID did not select the exact SCIM user")
	}
	user := provision("Users", `{"externalId":"persistent-123","userName":"alice","region":"west"}`)
	group := provision("Groups", `{"externalId":"engineering","displayName":"Engineering","members":[]}`)
	patch := httptest.NewRequest("PATCH", "/scim/v2/Groups/"+group.ID, strings.NewReader(`{"Operations":[{"op":"add","path":"members","value":[{"value":"`+user.ID+`"}]}]}`))
	patch.Header.Set("Authorization", "Bearer "+secret)
	patched := httptest.NewRecorder()
	peer.ServeHTTP(patched, patch)
	if (d == nil && patched.Code != 204) || (d != nil && patched.Code != 200) {
		t.Fatalf("SCIM membership update returned %d", patched.Code)
	}

	for _, expected := range []int{200, 400} {
		payload := url.Values{"SAMLResponse": {form.SAMLResponse}, "RelayState": {form.RelayState}}
		post := httptest.NewRequest("POST", form.URL, strings.NewReader(payload.Encode()))
		post.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		post.AddCookie(w.Result().Cookies()[0])
		response := httptest.NewRecorder()
		s.ServeHTTP(response, post)
		if response.Code != expected {
			t.Fatalf("want %d, got %d %s", expected, response.Code, response.Body)
		}
	}
	if d == nil {
		who, version, ok := peer.dir.Lookup(t.Context(), session.NameID)
		if !ok || who.Subject != user.ID || who.Directory == "" {
			t.Fatal("missing managed identity")
		}
		d = &Device{Subject: session.NameID, UserID: who.Subject, Version: version}
		s, peer = peer, s
	}
	if d.Subject != session.NameID {
		t.Fatal("subject mismatch")
	}
	var result struct {
		Token   string `json:"access_token"`
		Refresh string `json:"refresh_token"`
	}
	post("/token", url.Values{"client_id": {client}, "device_code": {device.Code}, "grant_type": {deviceGrant}}, &result)
	if result.Token == "" || result.Refresh == "" {
		t.Fatal("missing device or refresh token")
	}
	// Two independent handles race to use the same refresh token. Replay
	// detection must retire the winning successor in the same commit.
	next := [2]string{digest(RandomID()), digest(RandomID())}
	outcomes := make(chan error, 2)
	for i, service := range []*Service{s, peer} {
		go func() {
			_, err := service.credentials.RotateRefresh(t.Context(), digest(result.Refresh), next[i], time.Now())
			outcomes <- err
		}()
	}
	first, second := <-outcomes, <-outcomes
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, ErrReplay) {
		t.Fatalf("rotation outcomes %v, %v", first, second)
	}
	for _, key := range next {
		if _, err := peer.credentials.RotateRefresh(t.Context(), key, digest(RandomID()), time.Now()); !errors.Is(err, ErrInvalidGrant) {
			t.Fatal("refresh family survived replay", err)
		}
	}
	// Exercise the portable issuer with realistic, high-cardinality claims.
	var wide string
	if cfg.DirectoryFile != "" {
		groups := make([]string, 100)
		for i := range groups {
			groups[i] = RandomID()
		}
		s.assignments.Manual = map[string][]string{d.UserID: groups}
		prepared, err := s.prepareToken(t.Context(), *d, false)
		wide = prepared.value
		if err != nil || len(wide) <= 4096 || len(wide) > MaxAccessTokenBytes {
			t.Fatalf("wide access token length %d: %v", len(wide), err)
		}
		for i := range groups {
			groups[i] += RandomID() + RandomID() + RandomID()
		}
		if _, err := s.prepareToken(t.Context(), *d, false); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("oversized access token: %v", err)
		}
		delete(s.assignments.Manual, d.UserID)
	}
	if path := os.Getenv("ANTFLY_TEST_FIXTURE_DIR"); path != "" {
		if wide != "" {
			if err := os.WriteFile(filepath.Join(path, "wide.jwt"), []byte(wide), 0600); err != nil {
				t.Fatal(err)
			}
		}
		jwks := httptest.NewRecorder()
		s.ServeHTTP(jwks, httptest.NewRequest("GET", "/jwks", nil))
		if jwks.Code != 200 {
			t.Fatal("JWKS unavailable")
		}
		// Backdate a second correctly signed credential for expiry tests.
		identity, _, ok := s.resolve(t.Context(), *d)
		if !ok {
			t.Fatal("missing active user")
		}
		short, err := s.issuer.Issue(identity, client, time.Now().Add(-Lifetime+20*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for name, data := range map[string][]byte{"oauth.jwks": jwks.Body.Bytes(), "oauth.jwt": []byte(result.Token), "expiring.jwt": []byte(short)} {
			if err := os.WriteFile(filepath.Join(path, name), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
}
