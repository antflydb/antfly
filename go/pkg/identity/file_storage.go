package identity

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
)

// FileStorage holds exclusive locks for its lifetime. Pending device flows
// expire on restart. Replay records and refresh families survive restarts.
type FileStorage struct {
	*Directory
	*localCredentials
}

var _ Storage = (*FileStorage)(nil)

func OpenFileStorage(scope StorageScope, directoryFile, grantFile, scimToken string) (*FileStorage, error) {
	if scope.Issuer == "" || scope.Audience == "" || scope.Realm == "" || grantFile == "" {
		return nil, ErrInvalid
	}
	if err := validateFiles(Config{DirectoryFile: directoryFile, GrantFile: grantFile}); err != nil {
		return nil, err
	}
	dir, err := OpenDirectory(directoryFile, scope.Realm, scimToken)
	if err != nil {
		return nil, err
	}
	grants, err := openGrants(grantFile, scope.binding())
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	return &FileStorage{dir, &localCredentials{grantStore: grants, sessions: &memorySessions{}}}, nil
}

func (f *FileStorage) Close() error {
	return errors.Join(f.localCredentials.close(), f.Directory.Close())
}

// Preserve the existing ledger binding across upgrades.
func (s StorageScope) binding() string {
	return digest(strings.Join([]string{s.Issuer, s.Audience, s.Realm, s.ClientID}, "\x00"))
}

type localCredentials struct {
	*grantStore
	sessions Sessions
	// Keep Close separate from the ledger mutex. The session callback can
	// itself commit a grant, and signing takes place between callbacks.
	lifecycle sync.RWMutex
	closed    bool
}

func (l *localCredentials) close() error {
	l.lifecycle.Lock()
	defer l.lifecycle.Unlock()
	l.closed = true
	return l.grantStore.close()
}

func (l *localCredentials) update(ctx context.Context, change func(map[string]*Device) error) error {
	l.lifecycle.RLock()
	defer l.lifecycle.RUnlock()
	if l.closed {
		return ErrUnavailable
	}
	var result error
	if err := l.sessions.Update(ctx, func(m map[string]*Device) { result = change(m) }); err != nil {
		return ErrUnavailable
	}
	return result
}

func (l *localCredentials) CreateDevice(ctx context.Context, key, code string, offline bool, expires time.Time) error {
	return l.update(ctx, func(m map[string]*Device) error {
		now := time.Now()
		if !validDigest(key) || !validDigest(code) || !expires.After(now) || expires.After(now.Add(deviceLifetime)) {
			return ErrInvalidGrant
		}
		for id, d := range m {
			if !d.Expires.After(now) {
				delete(m, id)
				continue
			}
			if d.UserCode == code || id == key {
				return ErrConflict
			}
		}
		if len(m) >= 1024 {
			return ErrUnavailable
		}
		m[key] = &Device{Offline: offline, UserCode: code, Expires: expires}
		return nil
	})
}

func (l *localCredentials) BindBrowser(ctx context.Context, code string, c BrowserChallenge) error {
	return l.update(ctx, func(m map[string]*Device) error {
		if code == "" || c.Nonce == "" || c.Browser == "" {
			return ErrInvalidGrant
		}
		var found *Device
		for _, d := range m {
			if d.Browser == c.Browser {
				return ErrConflict
			}
			if d.UserCode == code && d.Expires.After(time.Now()) {
				found = d
			}
		}
		if found == nil {
			return ErrInvalidGrant
		}
		found.UserCode = ""
		found.Browser, found.Nonce, found.PKCE, found.RequestID = c.Browser, c.Nonce, c.PKCE, c.RequestID
		return nil
	})
}

func (l *localCredentials) ClaimBrowser(ctx context.Context, binding string) (string, Device, error) {
	var key string
	var selected Device
	err := l.update(ctx, func(m map[string]*Device) error {
		for id, d := range m {
			if binding != "" && d.Browser == binding && d.Expires.After(time.Now()) {
				selected = *d
				d.Browser, d.PKCE, d.RequestID = "", "", ""
				key = id
				return nil
			}
		}
		return ErrInvalidGrant
	})
	if err != nil {
		return "", Device{}, err
	}
	return key, selected, nil
}

func (l *localCredentials) ApproveDevice(ctx context.Context, key string, a Device) error {
	return l.update(ctx, func(m map[string]*Device) error {
		d := m[key]
		return d.approve(a)
	})
}

func (l *localCredentials) RedeemDevice(ctx context.Context, key, initialRefresh string, now time.Time) (Device, error) {
	return l.redeemDevice(ctx, key, initialRefresh, now, nil)
}

func (l *localCredentials) RedeemDeviceChecked(ctx context.Context, key, initialRefresh string, now time.Time, prepare TokenPreparer) (Device, error) {
	if prepare == nil {
		return Device{}, ErrInvalidGrant
	}
	return l.redeemDevice(ctx, key, initialRefresh, now, prepare)
}

func (l *localCredentials) redeemDevice(ctx context.Context, key, initialRefresh string, now time.Time, prepare TokenPreparer) (Device, error) {
	var observed Device
	var denied bool
	if prepare != nil {
		// Never call the directory or signer under the sessions lock.
		err := l.update(ctx, func(m map[string]*Device) error {
			d := m[key]
			if err := d.poll(transitionTime(now)); err != nil {
				return err
			}
			observed = *d
			observed.SSO = slices.Clone(d.SSO)
			return nil
		})
		if err != nil {
			return Device{}, err
		}
		_, err = prepare(ctx, observed)
		if err != nil && !errors.Is(err, ErrInvalidGrant) {
			return Device{}, err
		}
		denied = err != nil
	}
	var result Device
	err := l.update(ctx, func(m map[string]*Device) error {
		d := m[key]
		now = transitionTime(now)
		if err := d.poll(now); err != nil {
			return err
		}
		// The lock covers consumption and first issuance. A crash discards
		// every device, so even an uncertain write cannot be redeemed twice.
		if prepare != nil && (d.Subject != observed.Subject || d.UserID != observed.UserID ||
			d.Version != observed.Version || !d.Expires.Equal(observed.Expires) ||
			d.Offline != observed.Offline || !slices.Equal(d.SSO, observed.SSO)) {
			return ErrInvalidGrant
		}
		if denied {
			delete(m, key)
			return ErrDeviceDenied
		}
		if d.Offline {
			if err := l.issue(*d, initialRefresh, now); err != nil {
				return err
			}
		}
		delete(m, key)
		result = *d
		result.SSO = slices.Clone(d.SSO)
		return nil
	})
	if err != nil {
		return Device{}, err
	}
	return result, nil
}

func (d *Device) approve(a Device) error {
	if d == nil || d.Browser != "" || d.Subject != "" || a.Subject == "" || a.UserID == "" || d.Nonce == "" || d.Nonce != a.Nonce || !d.Expires.After(time.Now()) {
		return ErrInvalidGrant
	}
	d.Subject, d.UserID, d.Version, d.SSO, d.Nonce = a.Subject, a.UserID, a.Version, slices.Clone(a.SSO), ""
	return nil
}

func (d *Device) poll(now time.Time) error {
	if d == nil || !d.Expires.After(now) {
		return ErrInvalidGrant
	}
	if now.Before(d.NextPoll) {
		d.Interval += 5 * time.Second
		d.NextPoll = now.Add(d.Interval)
		return ErrSlowDown
	}
	if d.Subject == "" {
		if d.Interval == 0 {
			d.Interval = defaultPollSeconds * time.Second
		}
		d.NextPoll = now.Add(d.Interval)
		return ErrPending
	}

	return nil
}
