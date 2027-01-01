// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"golang.org/x/sync/errgroup"
)

const (
	maxArchiveStreams = 4
	archiveRangeSize  = 32 << 20
)

// Reserve slots before opening any HTTP connections. Independent output
// roots on one worker share a directory. Never unlink a slot: other processes
// can still hold its inode. Process exit releases the locks, including on crash.
func reserveArchiveStreams(dir string, width int) (func(), error) {
	if width < 1 || width > maxArchiveStreams {
		return nil, fmt.Errorf("invalid archive stream count %d", width)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	// Serialize reservation, not transfers. Do not wait for slots while
	// retaining a partial reservation or the acquisition lock.
	gate := flock.New(filepath.Join(dir, "admission"))
	if err := gate.Lock(); err != nil {
		return nil, err
	}
	defer gate.Close()
	var held []*flock.Flock
	release := func() {
		for _, slot := range held {
			slot.Close()
		}
	}
	for i := 0; i < maxArchiveStreams; i++ {
		slot := flock.New(filepath.Join(dir, fmt.Sprintf("stream-%d", i)))
		ok, err := slot.TryLock()
		if err != nil {
			release()
			return nil, err
		}
		if !ok {
			continue
		}
		held = append(held, slot)
		if len(held) == width {
			return release, nil
		}
	}
	release()
	return nil, fmt.Errorf("archive stream budget busy: need %d of %d slots, %d available", width, maxArchiveStreams, len(held))
}

// The prefix is always suitable for the ordinary single-stream resume path.
// Each worker owns just one private range. The coordinator alone appends
// ranges in order, so a crash cannot leave a sparse hole in the prefix.
// Parts live beside the metadata-bound prefix, under the same corpus lock.
type archiveRange struct {
	start, end int64 // exclusive end
	path       string
}

type rangeThrottle struct{ wait time.Duration }

func (t *rangeThrottle) Error() string {
	return fmt.Sprintf("archive rate limited; retry after %s", t.wait)
}

func rangeDelay(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value != "" && value[0] >= '0' && value[0] <= '9' {
		// Check the entire field first. An overflowing prefix can otherwise
		// hide a malformed suffix behind a range error.
		for i := range len(value) {
			if value[i] < '0' || value[i] > '9' {
				return 0
			}
		}
		// ParseInt saturates on overflow. Clamp before scaling to nanoseconds.
		secs, _ := strconv.ParseInt(value, 10, 64)
		const maxSeconds = int64(math.MaxInt64 / time.Second)
		return time.Duration(min(secs, maxSeconds)) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		return max(0, when.Sub(now))
	}
	return 0
}

func (part archiveRange) fetch(ctx context.Context, client *http.Client, source string, size int64) error {
	// A checkpoint is valid only for this exact interval and content hash.
	n := part.end - part.start
	if ok, err := part.valid(); err != nil || ok {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", part.start, part.end-1))
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode == 429 || response.StatusCode == 503 {
		return &rangeThrottle{rangeDelay(response.Header.Get("Retry-After"), time.Now())}
	}
	expected := fmt.Sprintf("bytes %d-%d/%d", part.start, part.end-1, size)
	if response.StatusCode != http.StatusPartialContent || response.Header.Get("Content-Range") != expected ||
		(response.ContentLength != -1 && response.ContentLength != n) || response.Uncompressed ||
		(response.Header.Get("Content-Encoding") != "" && response.Header.Get("Content-Encoding") != "identity") {
		return fmt.Errorf("expected %s, rejected archive range response (HTTP %d)", expected, response.StatusCode)
	}
	file, err := os.OpenFile(part.path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			file.Close()
		}
	}()
	hash := sha256.New()
	copied, err := io.Copy(io.MultiWriter(file, hash), io.LimitReader(response.Body, n+1))
	if err != nil {
		return err
	}
	if copied != n {
		return fmt.Errorf("archive range: expected %d bytes, received %d", n, copied)
	}
	// Scratch parts are disposable. Append a fixed-size digest, then sync
	// only the contiguous prefix once per wave. A torn part is a cache miss.
	if _, err := file.Write(hash.Sum(nil)); err != nil {
		return err
	}
	closed = true
	return file.Close()
}

func (part archiveRange) valid() (bool, error) {
	file, err := os.Open(part.path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil || stat.Size() != part.end-part.start+sha256.Size {
		return false, err
	}
	hash := sha256.New()
	if _, err := io.CopyN(hash, file, part.end-part.start); err != nil {
		return false, err
	}
	var digest [sha256.Size]byte
	if _, err := io.ReadFull(file, digest[:]); err != nil {
		return false, err
	}
	return bytes.Equal(digest[:], hash.Sum(nil)), nil
}

// Keep checkpoints out of the public .partial-* prefix namespace.
func archiveRangeDir(prefix string) string {
	id := sha256.Sum256([]byte(filepath.Base(prefix)))
	return filepath.Join(filepath.Dir(prefix), fmt.Sprintf(".ranges-%x", id))
}

func archiveWave(dir string, offset, size, chunkSize int64, width int) []archiveRange {
	parts := make([]archiveRange, 0, width)
	for offset < size && len(parts) < width {
		end := offset + min(size-offset, chunkSize-offset%chunkSize)
		parts = append(parts, archiveRange{offset, end, filepath.Join(dir, fmt.Sprintf("%d-%d", offset, end))})
		offset = end
	}
	return parts
}

// A crash can advance the contiguous prefix without unlinking any scratch
// parts. Keep only intervals still reachable in the next four slots, even
// if the new process has a different width. No directory scan per wave.
func resumeArchiveRanges(dir string, offset, size, chunkSize int64) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return pruneArchiveRanges(dir, archiveWave(dir, offset, size, chunkSize, maxArchiveStreams))
}

// Only discard files owned by this transfer. A complete or single-stream
// resume can also encounter a leftover directory, without entering fetch.
func pruneArchiveRanges(dir string, keep []archiveRange) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) && len(keep) == 0 {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("expected archive scratch directory at %s", dir)
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(64)
		if err == io.EOF {
			if len(keep) == 0 {
				return os.Remove(dir)
			}
			return nil
		}
		if err != nil {
			return err
		}
	entries:
		for _, entry := range entries {
			name := entry.Name()
			left, right, ok := strings.Cut(name, "-")
			start, err1 := strconv.ParseInt(left, 10, 64)
			end, err2 := strconv.ParseInt(right, 10, 64)
			if !ok || err1 != nil || err2 != nil || start < 0 || start >= end || end-start > archiveRangeSize ||
				name != fmt.Sprintf("%d-%d", start, end) || !entry.Type().IsRegular() {
				return fmt.Errorf("unexpected archive checkpoint %q", name)
			}
			for _, part := range keep {
				if name == filepath.Base(part.path) {
					continue entries
				}
			}
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
}

func appendArchiveRanges(client *http.Client, file *os.File, source string, offset, size int64, streams int, chunkSize int64) error {
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	dir := archiveRangeDir(file.Name())
	if err := resumeArchiveRanges(dir, offset, size, chunkSize); err != nil {
		return err
	}
	for offset < size {
		batch := archiveWave(dir, offset, size, chunkSize, streams)
		// Back off the entire wave. Honor a long Retry-After by stopping
		// and leaving all verified parts available to the operator.
		for attempt := 0; ; attempt++ {
			group, ctx := errgroup.WithContext(context.Background())
			var results [maxArchiveStreams]error
			for i, part := range batch {
				group.Go(func() error {
					results[i] = part.fetch(ctx, client, source, size)
					return results[i]
				})
			}
			err := group.Wait()
			if err == nil {
				break
			}
			var throttle *rangeThrottle
			if !errors.As(err, &throttle) {
				return err
			}
			delay := time.Second << attempt
			// Wait returns only the first error. A concurrent rejection
			// or disk error must still stop the transfer, even when the
			// throttle won the race to cancel the other requests.
			for _, result := range results[:len(batch)] {
				switch {
				case result == nil, errors.Is(result, context.Canceled):
				case errors.As(result, &throttle):
					delay = max(throttle.wait, delay)
				default:
					return result
				}
			}
			if attempt >= 2 || delay > time.Minute {
				return &rangeThrottle{delay}
			}
			time.Sleep(delay)
		}
		for _, part := range batch {
			in, err := os.Open(part.path)
			if err != nil {
				return err
			}
			_, err = io.CopyN(file, in, part.end-part.start)
			in.Close()
			if err != nil {
				return err
			}
		}
		if err := file.Sync(); err != nil {
			return err
		}
		for _, part := range batch {
			if err := os.Remove(part.path); err != nil {
				return err
			}
		}
		offset = batch[len(batch)-1].end
	}
	return nil
}
