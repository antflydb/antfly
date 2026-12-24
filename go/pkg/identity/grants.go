package identity

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/gofrs/flock"
)

const RefreshLifetime = 8 * time.Hour
const maxRecords = 65536
const maxSnapshotBytes = 64 << 20

// ErrInvalidGrant denotes an absent, expired or invalid credential.
var ErrInvalidGrant = errors.New("invalid or expired grant")

// ErrReplay denotes a repeated assertion or a spent refresh credential.
var ErrReplay = errors.New("replayed authorization")

// ErrUnavailable indicates that durable authorization cannot be established.
var ErrUnavailable = errors.New("authorization state unavailable")

// Only digests are persisted. All rotations share a revocation family and
// an absolute deadline. The stored subject never carries cached permissions.
type refreshRecord struct {
	Family, Subject, UserID string
	Version                 uint64
	Until                   time.Time
	Used                    bool
}

func (g refreshRecord) device() Device {
	return Device{Subject: g.Subject, UserID: g.UserID, Version: g.Version, Expires: g.Until}
}

type ledger struct {
	Binding string
	Replays map[string]time.Time
	Refresh map[string]refreshRecord
}

type grantStore struct {
	mu     sync.Mutex
	path   string
	lock   *flock.Flock
	data   ledger
	broken bool
}

func validDigest(key string) bool {
	if len(key) != sha256.Size*2 {
		return false
	}
	for _, c := range key {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func digest(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// Reject oversized encodings before publication, including the final newline.
type snapshotWriter struct {
	io.Writer
	remaining int
}

func (w *snapshotWriter) Write(p []byte) (int, error) {
	if len(p) > w.remaining {
		return 0, ErrCapacity
	}
	n, err := w.Writer.Write(p)
	w.remaining -= n
	return n, err
}

// Publish only a complete, owner-readable snapshot and fsync the parent on
// Unix. Callers must stop issuing credentials on any uncertain commit.
func writePrivate(path string, value any) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".identity-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(&snapshotWriter{f, maxSnapshotBytes}).Encode(value); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

func readPrivate(path string, value any) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || (runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0) || info.Size() > maxSnapshotBytes {
		return ErrUnavailable
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err = dec.Decode(value); err != nil {
		return ErrUnavailable
	}
	if dec.Decode(&struct{}{}) != io.EOF {
		return ErrUnavailable
	}
	return nil
}

func openGrants(path, binding string) (*grantStore, error) {
	if path == "" {
		return nil, ErrUnavailable
	}
	s := &grantStore{path: path, lock: flock.New(path + ".lock"), data: ledger{binding, map[string]time.Time{}, map[string]refreshRecord{}}}
	if ok, err := s.lock.TryLock(); err != nil || !ok {
		return nil, ErrUnavailable
	}
	var data ledger
	err := readPrivate(path, &data)
	if errors.Is(err, os.ErrNotExist) {
		err = writePrivate(path, s.data)
	} else if err == nil {
		if data.Binding != binding || data.Replays == nil || data.Refresh == nil || len(data.Refresh)+len(data.Replays) > maxRecords {
			err = ErrUnavailable
		}
		s.data = data
	}
	if err != nil {
		_ = s.lock.Unlock()
		return nil, ErrUnavailable
	}
	return s, nil
}
func (s *grantStore) close() error { return s.lock.Unlock() }

// A replay or revocation can remove a whole family even when the caller's
// grant is rejected. Persist that transition before returning the outcome.
func (s *grantStore) update(now time.Time, change func(*ledger) (bool, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken {
		return ErrUnavailable
	}
	next := ledger{s.data.Binding, maps.Clone(s.data.Replays), maps.Clone(s.data.Refresh)}
	maps.DeleteFunc(next.Replays, func(_ string, t time.Time) bool { return !now.Before(t) })
	maps.DeleteFunc(next.Refresh, func(_ string, g refreshRecord) bool { return !now.Before(g.Until) })
	dirty, err := change(&next)
	if !dirty {
		return err
	}
	if len(next.Refresh)+len(next.Replays) > maxRecords {
		return ErrUnavailable
	}
	if writeErr := writePrivate(s.path, next); writeErr != nil {
		s.broken = !errors.Is(writeErr, ErrCapacity)
		return ErrUnavailable
	}
	s.data = next
	return err
}
func (s *grantStore) ConsumeAssertion(ctx context.Context, key string, until time.Time) error {
	if ctx.Err() != nil {
		return ErrUnavailable
	}
	now := time.Now()
	if !validDigest(key) || !until.After(now) || until.After(now.Add(24*time.Hour)) {
		return ErrInvalidGrant
	}
	return s.update(now, func(l *ledger) (bool, error) {
		if _, found := l.Replays[key]; found {
			return false, ErrReplay
		}
		l.Replays[key] = until
		return true, nil
	})
}
func (s *grantStore) issue(d Device, key string, now time.Time) error {
	return s.update(now, func(l *ledger) (bool, error) {
		if d.UserID == "" || d.Subject == "" || !d.Expires.After(now) {
			return false, ErrInvalidGrant
		}
		if _, exists := l.Refresh[key]; exists || !validDigest(key) {
			return false, ErrInvalidGrant
		}
		l.Refresh[key] = refreshRecord{Family: RandomID(), Subject: d.Subject, UserID: d.UserID, Version: d.Version, Until: now.Add(RefreshLifetime)}
		return true, nil
	})
}

func (s *grantStore) RevokeRefresh(ctx context.Context, key string, now time.Time) error {
	_, err := s.exchange(ctx, key, "", now, nil)
	return err
}

func (s *grantStore) RotateRefreshChecked(ctx context.Context, old, next string, now time.Time, prepare RefreshPreparer) error {
	if !validDigest(next) || prepare == nil {
		return ErrInvalidGrant
	}
	_, err := s.exchange(ctx, old, next, now, prepare)
	return err
}

func (s *grantStore) RotateRefresh(ctx context.Context, key, replacement string, now time.Time) (Device, error) {
	if !validDigest(replacement) {
		return Device{}, ErrInvalidGrant
	}
	return s.exchange(ctx, key, replacement, now, nil)
}

func (s *grantStore) exchange(ctx context.Context, key, replacement string, now time.Time, prepare RefreshPreparer) (Device, error) {
	if ctx.Err() != nil {
		return Device{}, ErrUnavailable
	}
	if !validDigest(key) {
		return Device{}, ErrInvalidGrant
	}
	revoke := replacement == ""
	// Do not hold the ledger lock across a directory or signer call.
	// Check the exact same record under the write lock before publishing.
	var observed refreshRecord
	var rejected bool
	if prepare != nil {
		s.mu.Lock()
		observed = s.data.Refresh[key]
		broken := s.broken
		s.mu.Unlock()
		if broken {
			return Device{}, ErrUnavailable
		}
		if !observed.Until.After(now) {
			return Device{}, ErrInvalidGrant
		}
		if !observed.Used {
			_, err := prepare(ctx, observed.device())
			if err != nil && !errors.Is(err, ErrInvalidGrant) {
				return Device{}, err
			}
			rejected = err != nil
		}
	}
	var device Device
	err := s.update(now, func(l *ledger) (bool, error) {
		g, ok := l.Refresh[key]
		if !ok {
			return false, ErrInvalidGrant
		}
		if prepare != nil && !g.Used && g != observed {
			return false, ErrInvalidGrant
		}
		if g.Used || revoke || rejected {
			maps.DeleteFunc(l.Refresh, func(_ string, r refreshRecord) bool { return r.Family == g.Family })
			if revoke {
				return true, nil
			}
			if !g.Used {
				return true, ErrInvalidGrant
			}
			return true, ErrReplay
		}
		device = g.device()
		if _, exists := l.Refresh[replacement]; exists {
			return false, ErrInvalidGrant
		}
		l.Refresh[replacement] = g
		g.Used = true
		g.UserID, g.Subject = "", ""
		l.Refresh[key] = g
		return true, nil
	})
	if err != nil || revoke {
		return Device{}, err
	}
	return device, nil
}
