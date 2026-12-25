package identity

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
)

// DirectoryBackend owns provisioning, account linking and deactivation. Lookup
// must return only active accounts and a version that changes on offboarding.
type DirectoryBackend interface {
	http.Handler
	DirectoryLookup
	Close() error
}

// TokenIssuer must sign access tokens for the configured issuer and audience
// with Lifetime and only expose public verification keys through Keys.
type TokenIssuer interface {
	Issue(Identity, string, time.Time) (string, error)
	Keys() jose.JSONWebKeySet
}

func (i Issuer) Keys() jose.JSONWebKeySet {
	return jose.JSONWebKeySet{Keys: []jose.JSONWebKey{i.PublicKey()}}
}

// Adapters are scoped to a single issuer and directory. Nil optional fields
// select the local file directory, in-memory device sessions and default log.
type Adapters struct {
	Tokens TokenIssuer
	// OpenStorage supplies all persistence. It is mutually exclusive with
	// OpenDirectory, Sessions, DirectoryFile and GrantFile.
	OpenStorage   func(context.Context, StorageScope) (Storage, error)
	OpenDirectory func(realm string) (DirectoryBackend, error)
	Sessions      Sessions
	Audit         *slog.Logger
}

// Device holds private pending authorization state. Adapters must protect this
// data as credentials and discard it on expiration or successful redemption.
type Device struct {
	Offline                                                    bool
	NextPoll                                                   time.Time
	Interval                                                   time.Duration
	Expires                                                    time.Time
	UserCode, Browser, Nonce, PKCE, RequestID, Subject, UserID string
	Version                                                    uint64
	SSO                                                        []string
}

// Sessions executes an atomic read-modify-write operation per issuer. Call
// update exactly once, without retaining references after it returns. Default
// sessions are intentionally ephemeral and limited to 1,024 pending grants.
type Sessions interface {
	Update(context.Context, func(map[string]*Device)) error
}
type memorySessions struct {
	mu    sync.Mutex
	items map[string]*Device
}

func (m *memorySessions) Update(ctx context.Context, update func(map[string]*Device)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.items == nil {
		m.items = make(map[string]*Device)
	}
	update(m.items)
	return nil
}

// SCIM IDs, explicit local assignments and approved SSO values have disjoint
// namespaces. They can independently map to the same database role.
func (s *Service) resolve(ctx context.Context, d Device) (Identity, uint64, bool) {
	user, generation, err := s.resolveChecked(ctx, d)
	return user, generation, err == nil
}

func (s *Service) resolveChecked(ctx context.Context, d Device) (Identity, uint64, error) {
	var user Identity
	var version uint64
	if dir, ok := s.dir.(CheckedDirectoryLookup); ok {
		var err error
		user, version, err = dir.LookupChecked(ctx, d.Subject)
		if err != nil {
			return Identity{}, 0, err
		}
	} else {
		var found bool
		user, version, found = s.dir.Lookup(ctx, d.Subject)
		if ctx.Err() != nil {
			return Identity{}, 0, ErrUnavailable
		}
		if !found {
			return Identity{}, 0, ErrInvalidGrant
		}
	}
	if user.Subject == "" || (d.UserID != "" && (d.UserID != user.Subject || d.Version != version)) {
		return Identity{}, 0, ErrInvalidGrant
	}
	// Only the issuer's own assignments travel in a managed access token.
	// The database resolves native groups, roles and attributes at admission.
	groups := []string{}
	hasCatalogGrant := user.Directory != "" && (len(user.Groups) > 0 || len(user.Roles) > 0)
	if user.Directory == "" {
		groups = slices.Clone(user.Groups)
		for _, v := range groups {
			if reservedGroup(v) {
				return Identity{}, 0, ErrInvalidGrant
			}
		}
		for _, role := range user.Roles {
			groups = append(groups, "role-id:"+role)
		}
	} else {
		user.Roles = nil
		user.Attributes = nil
	}
	for _, v := range s.assignments.Manual[user.Subject] {
		if v != "" {
			groups = append(groups, "manual:"+v)
		}
	}
	for _, v := range d.SSO {
		if g := s.assignments.SSO[v]; g != "" {
			groups = append(groups, "sso:"+g)
		}
	}
	slices.Sort(groups)
	user.Groups = slices.Compact(groups)
	if (!hasCatalogGrant && len(user.Groups) == 0) || len(user.Groups) > 256 {
		return Identity{}, 0, ErrInvalidGrant
	}
	return user, version, nil
}

func reservedGroup(s string) bool {
	return strings.HasPrefix(s, "role-id:") || strings.HasPrefix(s, "manual:") || strings.HasPrefix(s, "sso:")
}

type Assignments struct {
	// Manual keys are immutable local SCIM user IDs. SSO keys are values from
	// the named, verified upstream group attribute. Values are local group IDs.
	Manual     map[string][]string
	GroupClaim string
	SSO        map[string]string
}

// Retain only the distinct upstream values needed at redemption. An IdP
// can report thousands of unrelated groups, and the sealed device record
// has a fixed size. Keep the original keys so removal of a mapping takes
// effect even if the device has already been approved.
func (a Assignments) selectedGroups(claims []string) []string {
	var selected []string
	seen := make(map[string]bool)
	for _, key := range claims {
		if a.SSO[key] != "" && !seen[key] {
			selected = append(selected, key)
			seen[key] = true
		}
	}
	return selected
}
