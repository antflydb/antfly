package identity

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testStore(t *testing.T) Storage {
	t.Helper()
	path := filepath.Join(t.TempDir(), "directory")
	store, err := OpenFileStorage(StorageScope{Issuer: "https://login.example", Audience: "database", Realm: "saml:test"}, path, path+".grants", RandomID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	})
	return store
}

func TestDirectoryConditionalProvisioning(t *testing.T) {
	store := testStore(t)
	ctx := t.Context()
	apply := func(change DirectoryChange) Resource {
		t.Helper()
		item, err := store.Apply(ctx, change)
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	user := apply(DirectoryChange{Kind: Users, Resource: Resource{External: "opaque", Name: "alice@example.org"}})
	if _, _, ok := store.Lookup(ctx, user.Name); ok {
		t.Fatal("linked by a profile field")
	}
	*user.Active = false
	if _, _, ok := store.Lookup(ctx, "opaque"); !ok {
		t.Fatal("mutable result aliased storage")
	}
	group := apply(DirectoryChange{Kind: Groups, Resource: Resource{External: "engineering", Display: "Team", Members: []Member{{user.ID}}}})
	old, revision, err := store.Read(ctx, Groups, group.ID)
	if err != nil {
		t.Fatal(err)
	}
	page, total, err := store.List(ctx, DirectoryQuery{Kind: Groups, Field: "externalid", Value: "engineering", Limit: 1})
	if err != nil || total != 1 || len(page) != 1 {
		t.Fatal("bad page", err)
	}
	page[0].Members[0].Value = "other"
	if who, _, ok := store.Lookup(ctx, "opaque"); !ok || len(who.Groups) != 1 {
		t.Fatal("mutable page aliased storage")
	}
	item, version, err := store.Read(ctx, Users, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	item.External = "different"
	if _, err := store.Apply(ctx, DirectoryChange{Kind: Users, ID: user.ID, Revision: version, Resource: item}); !errors.Is(err, ErrConflict) {
		t.Fatal("rebound subject", err)
	}
	apply(DirectoryChange{Kind: Users, ID: user.ID, Revision: version, Remove: true})
	if _, err := store.Apply(ctx, DirectoryChange{Kind: Groups, ID: group.ID, Revision: revision, Resource: old}); !errors.Is(err, ErrConflict) {
		t.Fatal("stale membership accepted", err)
	}
	if _, _, ok := store.Lookup(ctx, "opaque"); ok {
		t.Fatal("inactive account")
	}
	item, version, err = store.Read(ctx, Users, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	*item.Active = true
	apply(DirectoryChange{Kind: Users, ID: user.ID, Revision: version, Resource: item})
	if who, gen, ok := store.Lookup(ctx, "opaque"); !ok || len(who.Groups) != 0 || gen != 1 || who.Subject != user.ID {
		t.Fatal("lost generation or restored memberships")
	}
}

func TestStorageOneTimeTransitions(t *testing.T) {
	store := testStore(t)
	ctx := t.Context()
	key, code := digest(RandomID()), digest(RandomID())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	user, err := store.Apply(ctx, DirectoryChange{Kind: Users, Resource: Resource{External: "upstream", Name: "alice"}})
	check(err)
	check(store.CreateDevice(ctx, key, code, true, time.Now().Add(time.Minute)))
	challenge := BrowserChallenge{Browser: digest(RandomID()), Nonce: RandomID()}
	check(store.BindBrowser(ctx, code, challenge))
	selected, d, err := store.ClaimBrowser(ctx, challenge.Browser)
	check(err)
	if selected != key {
		t.Fatal("wrong pending device")
	}
	if _, _, err := store.ClaimBrowser(ctx, challenge.Browser); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("browser replay", err)
	}
	d.UserID, d.Subject = user.ID, "upstream"
	check(store.ApproveDevice(ctx, key, d))
	if err := store.ApproveDevice(ctx, key, d); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("repeat approval", err)
	}
	var wg sync.WaitGroup
	var successes, assertUses atomic.Int32
	if err := store.ConsumeAssertion(ctx, RandomID(), time.Now().Add(time.Minute)); !errors.Is(err, ErrInvalidGrant) {
		t.Fatal("raw assertion key accepted", err)
	}
	assertion := digest(RandomID())
	for range 12 {
		wg.Go(func() {
			if err := store.ConsumeAssertion(ctx, assertion, time.Now().Add(time.Minute)); err == nil {
				assertUses.Add(1)
			} else if !errors.Is(err, ErrReplay) {
				t.Error(err)
			}
			first := digest(RandomID())
			login, err := store.RedeemDevice(ctx, key, first, time.Now())
			if errors.Is(err, ErrInvalidGrant) {
				return
			}
			if err != nil || !login.Offline || login.UserID != user.ID {
				t.Error("redeem", err)
				return
			}
			successes.Add(1)
			next := digest(RandomID())
			if _, err = store.RotateRefresh(ctx, first, next, time.Now()); err != nil {
				t.Error(err)
			}
			if err = store.RevokeRefresh(ctx, next, time.Now()); err != nil {
				t.Error(err)
			}
			if _, err = store.RotateRefresh(ctx, next, digest(RandomID()), time.Now()); !errors.Is(err, ErrInvalidGrant) {
				t.Error("revoked refresh accepted")
			}
		})
	}
	wg.Wait()
	if successes.Load() != 1 || assertUses.Load() != 1 {
		t.Fatal("non-atomic consumption")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.ConsumeAssertion(cancelled, digest(RandomID()), time.Now().Add(time.Minute)); !errors.Is(err, ErrUnavailable) {
		t.Fatal("cancelled commit", err)
	}
}

func TestFileStorageCloseFencesOutstandingWork(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	scope := StorageScope{Issuer: "https://issuer.test", Audience: "db", Realm: "oidc:fixture"}
	secret := RandomID()
	open := func() *FileStorage {
		t.Helper()
		store, err := OpenFileStorage(scope, path, path+".grants", secret)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	}
	original := open()
	ctx := t.Context()
	now := time.Now()
	first := digest("initial")
	device := Device{UserID: "id", Subject: "opaque", Expires: now.Add(time.Minute)}
	if err := original.issue(device, first, now); err != nil {
		t.Fatal(err)
	}
	// Closing during an out-of-lock signer call must prevent its final
	// write from overwriting work committed by the next exclusive owner.
	var replacement *FileStorage
	second := digest("next")
	err := original.RotateRefreshChecked(ctx, first, digest("late"), now, func(context.Context, Device) (Identity, error) {
		if err := original.Close(); err != nil {
			t.Fatal(err)
		}
		replacement = open()
		if _, err := replacement.RotateRefresh(ctx, first, second, now); err != nil {
			t.Fatal(err)
		}
		return Identity{}, nil
	})
	if !errors.Is(err, ErrUnavailable) {
		t.Errorf("late rotation after close: %v", err)
	}
	if _, err := original.Apply(ctx, DirectoryChange{Kind: Users, Resource: Resource{External: "subject", Name: "alice"}}); !errors.Is(err, ErrUnavailable) {
		t.Errorf("closed directory write: %v", err)
	}
	if err := original.CreateDevice(ctx, digest("device"), digest("code"), true, now.Add(time.Minute)); !errors.Is(err, ErrUnavailable) {
		t.Errorf("closed device write: %v", err)
	}
	if err := replacement.Close(); err != nil {
		t.Fatal(err)
	}
	final := open()
	if _, err := final.RotateRefresh(ctx, second, digest("third"), time.Now()); err != nil {
		t.Errorf("replacement lost its committed state: %v", err)
	}
	if _, total, err := final.List(ctx, DirectoryQuery{Kind: Users, Limit: 1}); err != nil || total != 0 {
		t.Errorf("unexpected profile after close: %d %v", total, err)
	}
}
