package identity

import (
	"crypto/subtle"
	"errors"
	"strconv"
	"strings"
	"time"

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
	parts := strings.Fields(expression)
	if len(parts) == 0 {
		return "", "", false, nil
	}
	if len(parts) >= 3 && strings.EqualFold(parts[1], "eq") {
		value := strings.Join(parts[2:], " ")
		if strings.HasPrefix(value, "\"") {
			decoded, err := strconv.Unquote(value)
			if err == nil {
				return parts[0], decoded, true, nil
			}
		} else if len(parts) == 3 {
			return parts[0], value, true, nil
		}
	}
	return "", "", false, errors.New("expected a SCIM equality filter")
}
