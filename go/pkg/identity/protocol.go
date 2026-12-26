package identity

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coreos/go-oidc/v3/oidc"
)

// ValidateLogin binds an already verified ID token to this browser transaction.
// Call only after the provider verifier checks issuer, audience, expiry and signature.
func ValidateLogin(id *oidc.IDToken, nonce, clientID, access string) error {
	if id == nil || id.Subject == "" || id.IssuedAt.IsZero() || time.Until(id.IssuedAt) > time.Minute {
		return errors.New("missing or invalid login claims")
	}
	if len(nonce) == 0 || subtle.ConstantTimeCompare([]byte(nonce), []byte(id.Nonce)) != 1 {
		return errors.New("invalid login nonce")
	}
	var attrs map[string]any
	if err := id.Claims(&attrs); err != nil {
		return err
	}
	party, declared := attrs["azp"]
	if (declared || len(id.Audience) > 1) && party != clientID {
		return errors.New("invalid authorized party")
	}
	if id.AccessTokenHash != "" {
		return id.VerifyAccessToken(access)
	}
	return nil
}

// EqualityFilter decodes a single SCIM equality expression. Each resource
// handler decides which attributes are searchable.
func EqualityFilter(expression string) (string, string, bool, error) {
	return equalityFilter(expression, false)
}

// Filtered membership paths require a JSON string for the opaque member ID.
// Top-level filters also accept unquoted literals such as active eq true.
func equalityFilter(expression string, requireString bool) (string, string, bool, error) {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return "", "", false, nil
	}
	invalid := errors.New("expected a SCIM equality filter")
	token := func() string {
		end := strings.IndexFunc(expression, unicode.IsSpace)
		if end < 0 {
			return ""
		}
		part := expression[:end]
		expression = strings.TrimLeftFunc(expression[end:], unicode.IsSpace)
		return part
	}
	attribute := token()
	if attribute == "" || !strings.EqualFold(token(), "eq") || expression == "" || !utf8.ValidString(expression) {
		return "", "", false, invalid
	}
	// Tokenize only the attribute and operator. Whitespace inside a JSON
	// string belongs to the opaque identifier, including repeated spaces.
	if expression[0] == '"' {
		var value string
		if json.Unmarshal([]byte(expression), &value) != nil {
			return "", "", false, invalid
		}
		return attribute, value, true, nil
	}
	if requireString || strings.IndexFunc(expression, unicode.IsSpace) >= 0 || strings.Contains(expression, "\"") {
		return "", "", false, invalid
	}
	return attribute, expression, true, nil
}
