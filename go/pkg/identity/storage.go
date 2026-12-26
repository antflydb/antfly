package identity

import (
	"context"
	"errors"
	"time"
)

// StorageScope is fixed when opening a backend. Realm is the exact OIDC
// issuer or SAML entity ID prefixed by the protocol. Subject identifiers
// are opaque, case-sensitive values within that realm.
type StorageScope struct {
	Issuer, Audience, Realm, ClientID string
}

// Storage is a single realm-scoped handle. Close releases only this handle.
// A shared implementation must serialize each method across all replicas.
// Never fall back to local files on a backend error.
type Storage interface {
	DirectoryStore
	CredentialStore
	Close() error
}

type DirectoryLookup interface {
	// Lookup returns the active immutable user and credential generation.
	// Deactivation advances the generation even if the user is reactivated.
	Lookup(ctx context.Context, subject string) (Identity, uint64, bool)
}

// CheckedDirectoryLookup distinguishes a confirmed missing or inactive account
// (ErrInvalidGrant) from a transient lookup failure (ErrUnavailable).
type CheckedDirectoryLookup interface {
	LookupChecked(context.Context, string) (Identity, uint64, error)
}

// TokenPreparer resolves the account and signs an unpublished response.
// A store may call it again on a definite write conflict.
type TokenPreparer func(context.Context, Device) (Identity, error)

// RefreshPreparer remains a source-compatible alias for existing adapters.
type RefreshPreparer = TokenPreparer

// CheckedDeviceStore commits redemption and first refresh issuance only
// after preparation succeeds. ErrInvalidGrant from prepare retires the device
// with ErrDeviceDenied. Temporary failures leave the approval retryable.
type CheckedDeviceStore interface {
	RedeemDeviceChecked(ctx context.Context, key, initialRefresh string, now time.Time, prepare TokenPreparer) (Device, error)
}

var ErrDeviceDenied = errors.New("device authorization denied")

// CheckedRefreshStore prepares issuance before consuming a one-time grant.
// ErrInvalidGrant retires the family. Other preparation errors abort rotation.
// The caller must publish the prepared response only after a successful commit.
type CheckedRefreshStore interface {
	RotateRefreshChecked(ctx context.Context, oldKey, newKey string, now time.Time, prepare RefreshPreparer) error
}

type ResourceKind string

const (
	Users  ResourceKind = "Users"
	Groups ResourceKind = "Groups"
)

type DirectoryQuery struct {
	Kind          ResourceKind
	Field, Value  string
	Offset, Limit int
	OmitMembers   bool
}

// DirectoryChange is a full replacement after protocol validation. An empty
// ID creates a resource. Updates and removals compare the revision returned
// by Read. Never use a profile field as an account linking key.
type DirectoryChange struct {
	Kind     ResourceKind
	ID       string
	Revision uint64
	Remove   bool
	Resource Resource
}

// DirectoryStore contains no protocol handlers or provider credentials.
// Return detached snapshots. Apply must validate IDs, active membership,
// uniqueness and the precondition in the same commit as the mutation.
type DirectoryStore interface {
	DirectoryLookup
	Read(context.Context, ResourceKind, string) (Resource, uint64, error)
	List(context.Context, DirectoryQuery) (page []Resource, total int, err error)
	Apply(context.Context, DirectoryChange) (Resource, error)
}

// MembershipStore can apply ordered SCIM edits as a single final-state
// change without fetching a full roster. The two sets must be disjoint.
// A nil DisplayName leaves the group's profile unchanged.
type MembershipChange struct {
	Add, Remove []string
	DisplayName *string
}

type MembershipStore interface {
	ReadGroupMetadata(ctx context.Context, id string) (Resource, uint64, error)
	PatchMembers(ctx context.Context, id string, revision uint64, delta MembershipChange) error
}

// ProjectedMembershipStore returns the visible group at the exact commit
// of a delta, including deactivations that can occur without a group edit.
// Adapters without this operation use DirectoryStore's full replacement.
type ProjectedMembershipStore interface {
	MembershipStore
	PatchMembersAndRead(ctx context.Context, id string, delta MembershipChange) (Resource, error)
}

var (
	ErrCapacity = errors.New("identity change exceeds storage capacity")
	ErrNotFound = errors.New("identity record not found")
	ErrConflict = errors.New("identity conflict or stale revision")
	ErrInvalid  = errors.New("invalid identity record")
	ErrPending  = errors.New("device authorization pending")
	ErrSlowDown = errors.New("device polling too fast")
)

// BrowserChallenge contains the proof material for a single authorization.
// Browser binds the redirect state to the HttpOnly browser cookie.
type BrowserChallenge struct{ Browser, Nonce, PKCE, RequestID string }

// DeviceStore consumes one-time codes and verifies deadline and prior state
// inside each transition. Device keys, user codes and refresh keys are
// lowercase hex SHA-256 digests. ClaimBrowser returns the device key for approval. Redeem
// atomically consumes an approved device and, only for offline access,
// establishes the first refresh grant. Polling backoff is itself a write.
type DeviceStore interface {
	CreateDevice(ctx context.Context, key, userCode string, offline bool, expires time.Time) error
	BindBrowser(ctx context.Context, userCode string, challenge BrowserChallenge) error
	ClaimBrowser(ctx context.Context, binding string) (key string, device Device, err error)
	ApproveDevice(ctx context.Context, key string, approval Device) error
	RedeemDevice(ctx context.Context, key, initialRefresh string, now time.Time) (Device, error)
}

// CredentialStore never receives a raw assertion or bearer token. A replay
// must revoke the entire refresh family before returning ErrReplay. Limit
// every successor to its original family deadline and credential generation.
// Errors with uncertain commit status must fail closed with ErrUnavailable.
type CredentialStore interface {
	DeviceStore
	ConsumeAssertion(ctx context.Context, key string, expires time.Time) error
	RotateRefresh(ctx context.Context, oldKey, newKey string, now time.Time) (Device, error)
	RevokeRefresh(ctx context.Context, key string, now time.Time) error
}
