package identity

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Random versions prevent ABA when expired entries are reclaimed. Bind the
// entire record address and its deadline into the authenticated ciphertext.
type sealedEntry struct {
	Version string `json:"version"`
	Sealed  string `json:"sealed"`
	Expires int64  `json:"expires_unix"`
}

type credentialChange struct {
	Key      string `json:"key"`
	Expected string `json:"expected_version"`
	Observe  bool   `json:"observe,omitempty"`
	sealedEntry
}

type credentialTx struct {
	account map[string]string
	store   *nativeStore
	ctx     context.Context
	changes map[string]credentialChange
	dirty   bool
	outcome error // protocol response after a successful commit, e.g. slow_down
}

var scopeKey = "scope:" + strings.Repeat("0", 64)

func (s *nativeStore) aad(key string, e sealedEntry) []byte {
	return []byte("antfly-identity-v2/" + s.directory + "/" + s.binding + "/" + key + "/" + e.Version + "/" + strconv.FormatInt(e.Expires, 10))
}

func (t *credentialTx) load(key string, out any) error {
	var e sealedEntry
	if t.store.call(t.ctx, "GET", "credentials?key="+url.QueryEscape(key), nil, &e) != nil {
		return ErrUnavailable
	}
	t.changes[key] = credentialChange{Key: key, Expected: e.Version, Observe: true}
	if e == (sealedEntry{}) {
		return ErrInvalidGrant
	}
	if !nativeID(e.Version) || (key == scopeKey) != (e.Expires == 0) {
		return ErrUnavailable
	}
	data, err := base64.RawURLEncoding.DecodeString(e.Sealed)
	if err != nil {
		return ErrUnavailable
	}
	plaintext, err := t.store.aead.Open(nil, nil, data, t.store.aad(key, e))
	if err != nil || json.Unmarshal(plaintext, out) != nil {
		return ErrUnavailable
	}
	return nil
}

func (t *credentialTx) save(key string, value any, until time.Time) error {
	data, err := json.Marshal(value)
	if err != nil {
		return ErrUnavailable
	}
	e := sealedEntry{Version: digest(RandomID())[:32]}
	if !until.IsZero() {
		e.Expires = until.Unix()
		if until.Nanosecond() != 0 {
			e.Expires++
		}
	}
	e.Sealed = base64.RawURLEncoding.EncodeToString(t.store.aead.Seal(nil, nil, data, t.store.aad(key, e)))
	t.changes[key] = credentialChange{Key: key, Expected: t.changes[key].Expected, sealedEntry: e}
	t.dirty = true
	return nil
}

func (t *credentialTx) remove(key string) {
	t.changes[key] = credentialChange{Key: key, Expected: t.changes[key].Expected}
	t.dirty = true
}

// Every read is a commit precondition, including entries we only observed.
// Only a definite version conflict permits re-running a transition.
func (s *nativeStore) transact(ctx context.Context, change func(*credentialTx) error) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for attempt := 0; attempt < 12; attempt++ {
		t := credentialTx{ctx: ctx, store: s, changes: make(map[string]credentialChange)}
		if err := change(&t); err != nil {
			return err
		}
		if !t.dirty {
			return t.outcome
		}
		entries := make([]credentialChange, 0, len(t.changes))
		for _, e := range t.changes {
			entries = append(entries, e)
		}
		var result struct{ Committed bool }
		request := map[string]any{"entries": entries}
		if t.account != nil {
			request["account"] = t.account
		}
		err := s.call(ctx, "PUT", "credentials", request, &result)
		if err == ErrConflict {
			select {
			case <-ctx.Done():
				return ErrUnavailable
			case <-time.After(time.Millisecond << min(attempt, 6)):
				continue
			}
		}
		if err != nil || !result.Committed {
			return ErrUnavailable
		}
		return t.outcome
	}
	return ErrUnavailable
}

func (s *nativeStore) initialize(ctx context.Context) error {
	return s.transact(ctx, func(t *credentialTx) error {
		var binding string
		err := t.load(scopeKey, &binding)
		if err == ErrInvalidGrant {
			return t.save(scopeKey, s.binding, time.Time{})
		}
		if err != nil || binding != s.binding {
			return ErrUnavailable
		}
		return nil
	})
}

// The server checks expiry on every read and commit. Collection only
// recovers space, so a failed or conflicting sweep can wait for the next tick.
func (s *nativeStore) collect(ctx context.Context) {
	defer close(s.done)
	expiry := time.NewTimer(time.Minute)
	defer expiry.Stop()
	rosters := time.NewTimer(time.Minute)
	defer rosters.Stop()
	wake := s.cleanup
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			// Rate-limit a burst to one batch per tick. Hints during a
			// drain coalesce into a single final check.
			wake = nil
			rosters.Reset(0)
		case <-rosters.C:
			var result struct{ More bool }
			delay := time.Minute
			err := s.call(ctx, "POST", "maintenance", struct{}{}, &result)
			switch {
			case err == ErrConflict:
				delay = time.Second
			case err != nil:
				// Leave the timer armed even if the service restarts.
			case result.More:
				delay = 100 * time.Millisecond
			default:
				wake = s.cleanup
			}
			rosters.Reset(delay)
		case <-expiry.C:
			var result struct{ Removed int }
			delay := time.Minute
			if s.call(ctx, "PUT", "credentials", map[string]bool{"collect": true}, &result) == nil && result.Removed == 128 {
				delay = 100 * time.Millisecond
			}
			expiry.Reset(delay)
		}
	}
}

func (t *credentialTx) absent(key string, duplicate error) error {
	var ignored json.RawMessage
	switch t.load(key, &ignored) {
	case ErrInvalidGrant:
		return nil
	case nil:
		return duplicate
	default:
		return ErrUnavailable
	}
}

func (s *nativeStore) CreateDevice(ctx context.Context, key, code string, offline bool, expires time.Time) error {
	return s.transact(ctx, func(t *credentialTx) error {
		now := time.Now()
		if !validDigest(key) || !validDigest(code) || !expires.After(now) || expires.After(now.Add(deviceLifetime)) {
			return ErrInvalidGrant
		}
		if err := t.absent("device:"+key, ErrConflict); err != nil {
			return err
		}
		if err := t.absent("code:"+code, ErrConflict); err != nil {
			return err
		}
		if err := t.save("code:"+code, key, expires); err != nil {
			return err
		}
		return t.save("device:"+key, Device{Offline: offline, UserCode: code, Expires: expires}, expires)
	})
}

func (t *credentialTx) device(key string) (Device, error) {
	var d Device
	if !validDigest(key) {
		return d, ErrInvalidGrant
	}
	if err := t.load("device:"+key, &d); err != nil {
		return Device{}, err
	}
	if !d.Expires.After(time.Now()) {
		return Device{}, ErrInvalidGrant
	}
	return d, nil
}

func (s *nativeStore) BindBrowser(ctx context.Context, code string, c BrowserChallenge) error {
	if !validDigest(code) || c.Nonce == "" || c.Browser == "" {
		return ErrInvalidGrant
	}
	return s.transact(ctx, func(t *credentialTx) error {
		var key string
		if err := t.load("code:"+code, &key); err != nil {
			return err
		}
		d, err := t.device(key)
		if err != nil {
			return err
		}
		if d.UserCode != code {
			return ErrInvalidGrant
		}
		browser := "browser:" + digest(c.Browser)
		if err := t.absent(browser, ErrConflict); err != nil {
			return err
		}
		t.remove("code:" + code)
		d.UserCode = ""
		d.Browser, d.Nonce, d.PKCE, d.RequestID = c.Browser, c.Nonce, c.PKCE, c.RequestID
		if err := t.save(browser, key, d.Expires); err != nil {
			return err
		}
		return t.save("device:"+key, d, d.Expires)
	})
}

func (s *nativeStore) ClaimBrowser(ctx context.Context, binding string) (string, Device, error) {
	browser := "browser:" + digest(binding)
	var key string
	var selected Device
	err := s.transact(ctx, func(t *credentialTx) error {
		if err := t.load(browser, &key); err != nil {
			return err
		}
		d, err := t.device(key)
		if err != nil {
			return err
		}
		if binding == "" || d.Browser != binding {
			return ErrInvalidGrant
		}
		selected = d
		d.Browser, d.PKCE, d.RequestID = "", "", ""
		t.remove(browser)
		return t.save("device:"+key, d, d.Expires)
	})
	if err != nil {
		return "", Device{}, err
	}
	return key, selected, nil
}

func (s *nativeStore) ApproveDevice(ctx context.Context, key string, a Device) error {
	return s.transact(ctx, func(t *credentialTx) error {
		d, err := t.device(key)
		if err != nil {
			return err
		}
		if err := d.approve(a); err != nil {
			return err
		}
		return t.save("device:"+key, d, d.Expires)
	})
}

func transitionTime(now time.Time) time.Time {
	if current := time.Now(); current.After(now) {
		return current
	}
	return now
}

func (s *nativeStore) RedeemDevice(ctx context.Context, key, initial string, now time.Time) (Device, error) {
	return s.redeemDevice(ctx, key, initial, now, nil)
}

func (s *nativeStore) RedeemDeviceChecked(ctx context.Context, key, initial string, now time.Time, prepare TokenPreparer) (Device, error) {
	if prepare == nil {
		return Device{}, ErrInvalidGrant
	}
	return s.redeemDevice(ctx, key, initial, now, prepare)
}

// Re-resolve and re-sign after a definite CAS conflict. The same commit
// checks the account snapshot and consumes the one-time credential.
func (t *credentialTx) prepareToken(d Device, prepare TokenPreparer) error {
	id, err := prepare(t.ctx, d)
	if err != nil {
		return err
	}
	t.account = map[string]string{"id": id.Subject, "credential_generation": id.CredentialGeneration, "authorization_revision": id.AuthorizationRevision}
	return nil
}

func (s *nativeStore) redeemDevice(ctx context.Context, key, initial string, now time.Time, prepare TokenPreparer) (Device, error) {
	var result Device
	err := s.transact(ctx, func(t *credentialTx) error {
		d, err := t.device(key)
		if err != nil {
			return err
		}
		at := transitionTime(now)
		switch err := d.poll(at); err {
		case ErrSlowDown, ErrPending:
			t.outcome = err
			return t.save("device:"+key, d, d.Expires)
		case nil:
		default:
			return err
		}
		if prepare != nil {
			err := t.prepareToken(d, prepare)
			if errors.Is(err, ErrInvalidGrant) {
				t.remove("device:" + key)
				t.outcome = ErrDeviceDenied
				return nil
			}
			if err != nil {
				return err
			}
			at = transitionTime(now)
			if !d.Expires.After(at) {
				return ErrInvalidGrant
			}
		}
		if d.Offline {
			if !validDigest(initial) || d.UserID == "" {
				return ErrInvalidGrant
			}
			if err := t.absent("refresh:"+initial, ErrInvalidGrant); err != nil {
				return err
			}
			g := refreshRecord{Family: digest(RandomID()), Subject: d.Subject, UserID: d.UserID, Version: d.Version, Until: at.Add(RefreshLifetime)}
			if err := t.save("family:"+g.Family, initial, g.Until); err != nil {
				return err
			}
			if err := t.save("refresh:"+initial, g, g.Until); err != nil {
				return err
			}
		}
		t.remove("device:" + key)
		result = d
		return nil
	})
	if err != nil {
		return Device{}, err
	}
	return result, nil
}

func (s *nativeStore) ConsumeAssertion(ctx context.Context, key string, until time.Time) error {
	return s.transact(ctx, func(t *credentialTx) error {
		now := time.Now()
		if !validDigest(key) || !until.After(now) || until.After(now.Add(24*time.Hour)) {
			return ErrInvalidGrant
		}
		if err := t.absent("assertion:"+key, ErrReplay); err != nil {
			return err
		}
		return t.save("assertion:"+key, until, until)
	})
}

func (s *nativeStore) RotateRefreshChecked(ctx context.Context, old, next string, now time.Time, prepare RefreshPreparer) error {
	if !validDigest(next) || prepare == nil {
		return ErrInvalidGrant
	}
	_, err := s.exchange(ctx, old, next, now, prepare)
	return err
}

func (s *nativeStore) RotateRefresh(ctx context.Context, old, next string, now time.Time) (Device, error) {
	if !validDigest(next) {
		return Device{}, ErrInvalidGrant
	}
	return s.exchange(ctx, old, next, now, nil)
}

func (s *nativeStore) RevokeRefresh(ctx context.Context, key string, now time.Time) error {
	_, err := s.exchange(ctx, key, "", now, nil)
	return err
}

// Only the current digest in a live family is redeemable. Keep spent
// references until the absolute deadline so replay can retire every successor
// with a single conditional delete, even across replicas.
func (s *nativeStore) exchange(ctx context.Context, key, next string, now time.Time, prepare RefreshPreparer) (Device, error) {
	if !validDigest(key) {
		return Device{}, ErrInvalidGrant
	}
	var result Device
	err := s.transact(ctx, func(t *credentialTx) error {
		var g refreshRecord
		if err := t.load("refresh:"+key, &g); err != nil {
			return err
		}
		var current string
		family := "family:" + g.Family
		if err := t.load(family, &current); err != nil {
			return err
		}
		if !g.Until.After(transitionTime(now)) {
			return ErrInvalidGrant
		}
		if current != key || next == "" {
			t.remove(family)
			if next != "" {
				t.outcome = ErrReplay
			}
			return nil
		}
		if next == key {
			return ErrInvalidGrant
		}
		if err := t.absent("refresh:"+next, ErrInvalidGrant); err != nil {
			return err
		}
		result = g.device()
		if prepare != nil {
			err := t.prepareToken(result, prepare)
			if errors.Is(err, ErrInvalidGrant) {
				t.remove(family)
				t.outcome = ErrInvalidGrant
				return nil
			}
			if err != nil {
				return err
			}
		}
		// The encrypted record rounds expiry up to whole seconds. Enforce
		// the original precise deadline again after account lookup/signing.
		if !g.Until.After(transitionTime(now)) {
			return ErrInvalidGrant
		}
		if err := t.save(family, next, g.Until); err != nil {
			return err
		}
		if err := t.save("refresh:"+next, g, g.Until); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return Device{}, err
	}
	return result, nil
}
