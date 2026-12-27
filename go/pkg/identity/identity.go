// Package identity implements portable federation and directory protocols.
// Callers own database role assignment and live authorization decisions.
package identity

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"strings"
	"time"

	"github.com/crewjam/saml"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

func RandomID() string {
	var b [32]byte
	rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func ParseSAMLMetadata(data []byte) (*saml.EntityDescriptor, error) {
	var single saml.EntityDescriptor
	if err := xml.Unmarshal(data, &single); err == nil {
		if len(single.IDPSSODescriptors) > 0 {
			return &single, nil
		}
	} else {
		var set saml.EntitiesDescriptor
		if err := xml.Unmarshal(data, &set); err != nil {
			return nil, err
		}
		for i := range set.EntityDescriptors {
			if len(set.EntityDescriptors[i].IDPSSODescriptors) > 0 {
				return &set.EntityDescriptors[i], nil
			}
		}
	}
	return nil, errors.New("missing IdP SSO descriptor")
}
func SAMLAttributes(a *saml.Assertion) map[string][]string {
	attrs := make(map[string][]string)
	for _, statement := range a.AttributeStatements {
		for _, attr := range statement.Attributes {
			var values []string
			for _, v := range attr.Values {
				if s := strings.TrimSpace(v.Value); s != "" {
					values = append(values, s)
				}
				if v.NameID != nil {
					if s := strings.TrimSpace(v.NameID.Value); s != "" {
						values = append(values, s)
					}
				}
			}
			if len(values) > 0 {
				for _, name := range []string{attr.Name, attr.FriendlyName} {
					if key := strings.TrimSpace(name); key != "" {
						attrs[key] = append(attrs[key], values...)
					}
				}
			}
		}
	}
	return attrs
}

type Identity struct {
	// Populated only by an authoritative native directory.
	Directory, AuthorizationRevision, CredentialGeneration string
	Roles                                                  []string
	Subject                                                string
	Groups                                                 []string
	Attributes                                             map[string]string
}
type Issuer struct {
	URL, Audience string
	Key           *rsa.PrivateKey
}

func (i Issuer) PublicKey() jose.JSONWebKey {
	k := jose.JSONWebKey{Key: &i.Key.PublicKey, Use: "sig", Algorithm: "RS256"}
	fingerprint, err := k.Thumbprint(crypto.SHA256)
	if err != nil {
		panic(err)
	}
	k.KeyID = base64.RawURLEncoding.EncodeToString(fingerprint)
	return k
}

// MaxAccessTokenBytes is the raw bearer budget shared by HTTP and pgwire.
const MaxAccessTokenBytes = 16 << 10

const Lifetime = 5 * time.Minute

func (i Issuer) Issue(user Identity, client string, now time.Time) (string, error) {
	if user.Subject == "" || (user.Directory == "" && len(user.Groups) == 0) || i.URL == "" || i.Audience == "" || client == "" || i.Key == nil || i.Key.N.BitLen() < 2048 {
		return "", errors.New("missing identity or signing configuration")
	}
	opt := new(jose.SignerOptions).WithType("at+jwt").WithHeader("kid", i.PublicKey().KeyID)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: i.Key}, opt)
	if err != nil {
		return "", err
	}
	claims := map[string]any{"iss": i.URL, "sub": user.Subject, "aud": i.Audience, "iat": now.Unix(), "exp": now.Add(Lifetime).Unix(), "jti": RandomID(), "client_id": client, "groups": user.Groups}
	if user.Directory != "" {
		if !nativeID(user.Directory) || user.AuthorizationRevision == "" || user.CredentialGeneration == "" {
			return "", ErrInvalid
		}
		// Also enforce the compact wire format for direct callers of Issue.
		contributions := make([]string, 0)
		for _, group := range user.Groups {
			if strings.HasPrefix(group, "manual:") || strings.HasPrefix(group, "sso:") {
				contributions = append(contributions, group)
			}
		}
		claims["groups"] = contributions
		user.Attributes = nil
		claims["antfly_directory"] = user.Directory
		claims["antfly_revision"] = user.AuthorizationRevision
		claims["antfly_generation"] = user.CredentialGeneration
	}
	for k, v := range user.Attributes {
		if _, reserved := claims[k]; reserved || !strings.HasPrefix(k, "attr_") {
			return "", errors.New("unapproved attribute")
		}
		claims[k] = v
	}
	return jwt.Signed(signer).Claims(claims).Serialize()
}
