package identity

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/xml"
	"math/big"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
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
	s, err := New(t.Context(), Config{Issuer: "https://login.example", Audience: "db", SAMLMetadataFile: file, DirectoryFile: file + ".directory"}, Issuer{Key: key}, RandomID(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d := &login{userCode: RandomID(), expires: now.Add(time.Minute)}
	s.devices["device"] = d
	r := httptest.NewRequest("POST", "/activate", strings.NewReader("code="+d.userCode))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", s.issuer.URL)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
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
	active := true
	s.dir.data.Users["id"] = Resource{ID: "id", External: session.NameID, Active: &active}
	s.dir.data.Groups["team"] = Resource{External: "team", Members: []Member{{Value: "id"}}}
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
	if d.subject != session.NameID {
		t.Fatal("subject mismatch")
	}
}
