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
	"archive/zip"
	"bytes"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestArchiveSharedStreamBudget(t *testing.T) {
	dir := t.TempDir()
	release, err := reserveArchiveStreams(dir, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reserveArchiveStreams(dir, 2); err == nil {
		t.Fatal("exceeded worker budget")
	}
	last, err := reserveArchiveStreams(dir, 1)
	if err != nil {
		t.Fatal("failed reservation leaked a slot", err)
	}
	if _, err := reserveArchiveStreams(dir, 1); err == nil {
		t.Fatal("admitted fifth stream")
	}
	release()
	last()
	all, err := reserveArchiveStreams(dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	all()
}

func rangeFixture(t testing.TB, n int) ([]byte, archiveReceipt) {
	t.Helper()
	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	f, err := z.CreateHeader(&zip.FileHeader{Name: "test.pdf", Method: zip.Store})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write(bytes.Repeat([]byte("range-boundary"), n)); err != nil {
		t.Fatal(err)
	}
	if err = z.Close(); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()
	return b, archiveReceipt{File: archiveFile{SHA1: fmt.Sprintf("%x", sha1.Sum(b)), MD5: fmt.Sprintf("%x", md5.Sum(b))}}
}

func servePart(w http.ResponseWriter, data []byte, start, end int) {
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.WriteHeader(206)
	w.Write(data[start : end+1])
}

func TestArchiveDisjointRanges(t *testing.T) {
	data, receipt := rangeFixture(t, 200)
	var active, peak atomic.Int32
	both := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := active.Add(1)
		defer active.Add(-1)
		if n == 2 {
			peak.Store(n)
			select {
			case both <- struct{}{}:
			default:
			}
		}
		if n > 2 {
			t.Errorf("exceeded stream budget")
		}
		var start, end int
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil || start%512 != 0 || r.Header.Get("Accept-Encoding") != "identity" {
			t.Error("unexpected range")
			return
		}
		if start < 1024 && n == 1 {
			select {
			case <-both:
			case <-time.After(10 * time.Second):
				t.Error("no concurrent range")
			}
		}
		servePart(w, data, start, end)
	}))
	defer server.Close()
	receipt.URL = server.URL
	dest := filepath.Join(t.TempDir(), "source.zip")
	if err := downloadArchiveRanges(server.Client(), dest, &receipt, int64(len(data)), 2, 512); err != nil {
		t.Fatal(err)
	}
	if peak.Load() != 2 || receipt.SHA256 != fmt.Sprintf("%x", sha256.Sum256(data)) {
		t.Fatal("wrong concurrency or digest")
	}
	entries, err := os.ReadDir(filepath.Dir(dest))
	if err != nil || len(entries) != 1 {
		t.Fatalf("unreleased parts: %v %v", entries, err)
	}
}

func TestArchiveInterruptedWaveCleanup(t *testing.T) {
	// Previous width four. Two parts reached the prefix, the third
	// was only partially appended, and the fourth is still reusable.
	dir := t.TempDir()
	for _, part := range archiveWave(dir, 0, 2048, 256, 4) {
		if err := os.WriteFile(part.path, []byte("checkpoint"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := resumeArchiveRanges(dir, 600, 2048, 256); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "768-1024" {
		t.Fatalf("unexpected checkpoints: %v %v", entries, err)
	}
	for _, width := range []int{2, 3, 4} {
		parts := archiveWave(dir, 600, 2048, 256, width)
		if parts[0].start != 600 || parts[0].end != 768 || parts[1].path != filepath.Join(dir, entries[0].Name()) {
			t.Fatalf("resume shifted checkpoints: %v", parts)
		}
	}
}

func TestArchiveRejectsUnrelatedScratch(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "scratch")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(dir, "unrelated")
	if err := os.WriteFile(foreign, []byte("keep me"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := resumeArchiveRanges(dir, 0, 256, 256); err == nil {
		t.Fatal("unexpected files must not be discarded on restart")
	}
	if b, err := os.ReadFile(foreign); err != nil || string(b) != "keep me" {
		t.Fatal("unexpected file removed", err)
	}
	alias := filepath.Join(parent, "link")
	if err := os.Symlink(dir, alias); err != nil {
		t.Skip(err)
	}
	if err := resumeArchiveRanges(alias, 0, 256, 256); err == nil {
		t.Fatal("expected a private directory")
	}
}

func TestArchiveRangeRejectionWinsOverConcurrentThrottle(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "prefix")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var calls atomic.Int32
	ready := make(chan struct{})
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) > 2 {
			return nil, fmt.Errorf("unexpected retry")
		}
		response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}
		if r.Header.Get("Range") == "bytes=0-63" {
			<-ready
			response.StatusCode = http.StatusTooManyRequests
			response.Header.Set("Retry-After", "120")
		} else {
			close(ready)
			// Reproduce a response arriving just after the throttle.
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
				return nil, io.ErrUnexpectedEOF
			}
		}
		return response, nil
	})}
	err = appendArchiveRanges(client, file, "https://example.test/archive", 0, 128, 2, 64)
	if err == nil || !strings.Contains(err.Error(), "rejected archive range") || calls.Load() != 2 {
		t.Fatalf("lost concurrent range rejection: %v (%d requests)", err, calls.Load())
	}
}

func TestArchiveThrottleDelay(t *testing.T) {
	now := time.Unix(86400, 0).UTC()
	if got := rangeDelay(now.Add(37*time.Second).Format(http.TimeFormat), now); got != 37*time.Second {
		t.Fatal(got)
	}
	const limit = 9223372036 * time.Second
	for delay, want := range map[string]time.Duration{
		" 120 ":                 120 * time.Second,
		"4294967296":            4294967296 * time.Second,
		"9223372035":            limit - time.Second,
		"9223372036":            limit,
		"9223372037":            limit,
		"9223372036854775808":   limit,
		"18446744073709551616":  limit,
		"18446744073709551616x": 0,
		"-10":                   0,
		"+10":                   0,
		"":                      0,
	} {
		if got := rangeDelay(delay, now); got != want {
			t.Fatalf("Retry-After %q gave %v, want %v", delay, got, want)
		}
	}
}

func TestArchiveRangeResume(t *testing.T) {
	for _, corrupt := range []int{0, 247, 247 + sha256.Size} {
		data, _ := rangeFixture(t, 100)
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var start, end int
			fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			if start == 9 {
				calls.Add(1)
			}
			if start < 9 {
				t.Error("requested prefix")
			}
			servePart(w, data, start, end)
		}))
		defer server.Close()
		file, err := os.CreateTemp(t.TempDir(), "resume")
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if _, err = file.Write(data[:9]); err != nil {
			t.Fatal(err)
		}
		dir := archiveRangeDir(file.Name())
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		first := archiveRange{9, 256, filepath.Join(dir, "9-256")}
		if err := first.fetch(t.Context(), server.Client(), server.URL, int64(len(data))); err != nil {
			t.Fatal(err)
		}
		if corrupt != 0 {
			if err := os.WriteFile(first.path, make([]byte, corrupt), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := appendArchiveRanges(server.Client(), file, server.URL, 9, int64(len(data)), 2, 256); err != nil {
			t.Fatal(err)
		}
		actual, err := os.ReadFile(file.Name())
		if err != nil || !bytes.Equal(actual, data) || (corrupt != 0 && calls.Load() != 2) || (corrupt == 0 && calls.Load() != 1) {
			t.Fatalf("bad checkpoint reuse: %d", calls.Load())
		}
	}
}

func TestArchiveRejectsUnsafeRanges(t *testing.T) {
	data, initial := rangeFixture(t, 100)
	for _, mode := range []string{"ignored", "truncated", "excess", "wrong-offset", "encoding", "throttle", "checksum"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var start, end int
				fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
				if mode == "throttle" {
					w.Header().Set("Retry-After", "120")
					w.WriteHeader(429)
					return
				}
				if mode == "ignored" {
					w.Write(data)
					return
				}
				if mode == "wrong-offset" {
					start++
				}
				if mode == "encoding" {
					w.Header().Set("Content-Encoding", "gzip")
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.WriteHeader(206)
				w.(http.Flusher).Flush()
				payload := bytes.Clone(data[start : end+1])
				switch mode {
				case "truncated":
					payload = payload[:len(payload)-1]
				case "excess":
					payload = append(payload, 0)
				case "checksum":
					payload[0] ^= 1
				}
				w.Write(payload)
			}))
			defer server.Close()
			receipt := initial
			receipt.URL = server.URL
			dest := filepath.Join(t.TempDir(), "data.zip")
			if err := downloadArchiveRanges(server.Client(), dest, &receipt, int64(len(data)), 2, 512); err == nil {
				t.Fatal("bad range succeeded")
			}
			if _, err := os.Stat(dest); !os.IsNotExist(err) || receipt.SHA256 != "" {
				t.Fatal("published unverified data")
			}
		})
	}
}

// Same byte budget, server delay and final verification for both widths.
// Local latency harness, not an estimate of a public mirror's throughput.
func BenchmarkArchiveRanges(b *testing.B) {
	for _, delay := range []time.Duration{15 * time.Millisecond, 60 * time.Millisecond} {
		b.Run(delay.String(), func(b *testing.B) {
			benchmarkArchiveLatency(b, delay)
		})
	}
}
func benchmarkArchiveLatency(b *testing.B, delay time.Duration) {
	data, initial := rangeFixture(b, 1<<20)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(15 * time.Millisecond)
		if r.Header.Get("Range") == "" {
			for i := 0; i < len(data); i += 1 << 20 {
				time.Sleep(delay)
				w.Write(data[i:min(i+(1<<20), len(data))])
			}
			return
		}
		var start, end int
		fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		time.Sleep(delay)
		servePart(w, data, start, end)
	}))
	defer server.Close()
	initial.URL = server.URL
	for _, width := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("streams-%d", width), func(b *testing.B) {
			dir := b.TempDir()
			b.SetBytes(int64(len(data)))
			for i := 0; i < b.N; i++ {
				dest := filepath.Join(dir, fmt.Sprint(i))
				receipt := initial
				if err := downloadArchiveRanges(server.Client(), dest, &receipt, int64(len(data)), width, 1<<20); err != nil {
					b.Fatal(err)
				}
				if err := os.Remove(dest); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
