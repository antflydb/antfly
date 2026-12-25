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
func (s *grantStore) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A refresh can still be preparing a signature outside the mutex.
	// Its final update must observe shutdown before another owner can open.
	s.broken = true
	return s.lock.Unlock()
}

// Validate against the locked live record first. Missing grants and repeated
// assertions must not copy or traverse the entire ledger. Only real writes
// stage a detached snapshot and collect expired entries.
func (s *grantStore) snapshotLocked(now time.Time) ledger {
	next := ledger{s.data.Binding, maps.Clone(s.data.Replays), maps.Clone(s.data.Refresh)}
	maps.DeleteFunc(next.Replays, func(_ string, t time.Time) bool { return !now.Before(t) })
	maps.DeleteFunc(next.Refresh, func(_ string, g refreshRecord) bool { return !now.Before(g.Until) })
	return next
}

func (s *grantStore) commitLocked(next ledger) error {
	if len(next.Refresh)+len(next.Replays) > maxRecords {
		return ErrUnavailable
	}
	if writeErr := writePrivate(s.path, next); writeErr != nil {
		s.broken = !errors.Is(writeErr, ErrCapacity)
		return ErrUnavailable
	}
	s.data = next
	return nil
}

func (s *grantStore) ConsumeAssertion(ctx context.Context, key string, until time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken || ctx.Err() != nil {
		return ErrUnavailable
	}
	now := time.Now()
	if !validDigest(key) || !until.After(now) || until.After(now.Add(24*time.Hour)) {
		return ErrInvalidGrant
	}
	if s.data.Replays[key].After(now) {
		return ErrReplay
	}
	next := s.snapshotLocked(now)
	next.Replays[key] = until
	return s.commitLocked(next)
}

func (s *grantStore) issue(d Device, key string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken {
		return ErrUnavailable
	}
	at := transitionTime(now)
	if d.UserID == "" || d.Subject == "" || !d.Expires.After(at) || !validDigest(key) || s.data.Refresh[key].Until.After(at) {
		return ErrInvalidGrant
	}
	next := s.snapshotLocked(at)
	next.Refresh[key] = refreshRecord{Family: RandomID(), Subject: d.Subject, UserID: d.UserID, Version: d.Version, Until: now.Add(RefreshLifetime)}
	return s.commitLocked(next)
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
		if broken || ctx.Err() != nil {
			return Device{}, ErrUnavailable
		}
		if !observed.Until.After(transitionTime(now)) {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	// A canceled waiter must not consume a still-valid one-time grant
	// after a slow preparation or waiting for another snapshot write.
	if s.broken || ctx.Err() != nil {
		return Device{}, ErrUnavailable
	}
	at := transitionTime(now)
	g := s.data.Refresh[key]
	if !g.Until.After(at) || (prepare != nil && !g.Used && g != observed) {
		return Device{}, ErrInvalidGrant
	}
	if g.Used || revoke || rejected {
		// Publish retirement even when returning a replay or rejection.
		next := s.snapshotLocked(at)
		maps.DeleteFunc(next.Refresh, func(_ string, r refreshRecord) bool { return r.Family == g.Family })
		if err := s.commitLocked(next); err != nil || revoke {
			return Device{}, err
		}
		if !g.Used {
			return Device{}, ErrInvalidGrant
		}
		return Device{}, ErrReplay
	}
	if s.data.Refresh[replacement].Until.After(at) {
		return Device{}, ErrInvalidGrant
	}
	next := s.snapshotLocked(at)
	next.Refresh[replacement] = g
	g.Used = true
	g.UserID, g.Subject = "", ""
	next.Refresh[key] = g
	if err := s.commitLocked(next); err != nil {
		return Device{}, err
	}
	return next.Refresh[replacement].device(), nil
}
