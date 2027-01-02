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

// Package sources acquires and normalizes provider content independently of a
// scheduler, credential store, Cloud account, or database deployment.
package sources

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
)

const (
	ProviderGitHub             = "github"
	ProviderGoogleDrive        = "google_drive"
	ProviderGCS                = "gcs"
	ProviderS3                 = "s3"
	ProviderLocal              = "local"
	ProviderSlack              = "slack"
	ProviderDiscord            = "discord"
	ProviderGoogleWorkspace    = "google_workspace"
	ProviderMicrosoft365       = "microsoft_365"
	ImportModeSource           = "source"
	maxImportSourceObjects     = 10000
	maxImportSourceObjectBytes = 32 << 20
	sourceReadBytes            = "bytes"
)

var ErrInvalidInput = errors.New("invalid source input")

// These content-only failures allow a caller to record missing coverage
// separately from credential, revision and provider failures.
var ErrSourceByteLimit = fmt.Errorf("%w: source exceeds byte limit", ErrInvalidInput)
var ErrExtractorRequired = fmt.Errorf("%w: text extractor required", ErrInvalidInput)

// ErrSourceSelectionChanged denies access to a retained inventory when a
// complete listing by its verified owner no longer includes all parents.
// A new inventory may be synchronized. The old grant must not be renewed.
var ErrSourceSelectionChanged = fmt.Errorf("%w: retained message outside current selection", ErrInvalidInput)

var ErrInventoryIncomplete = errors.New("source inventory incomplete; start a new full run")

type SourceConfig = json.RawMessage
type Request struct {
	RetryQuarantined bool `json:",omitempty"`
	SourceNamespace  string
	Config           SourceConfig
	Mode             string
	Preview          bool
	RetrySourceKeys  []string
}
type Item struct {
	// ContentRef is a private acquisition checkpoint, never document metadata.
	OmittedPDFPages                                         []int  `json:",omitempty"` // Private acquisition diagnostics, never document metadata.
	ContentRef                                              string `json:",omitempty"`
	ID, Path, Filename, Revision, URL, SourceKind, ReadMode string
	// RelativeKey is this item's key relative to the source's own root,
	// independent of connection or bucket/prefix configuration: local and S3
	// strip their configured prefix, GCS strips its configured prefix, and
	// providers with no path-like key of their own (Drive, GitHub, and other
	// collaboration surfaces) leave this empty, in which case it defaults to
	// the item's native ID (see relativeKeyFor in document.go) since moving
	// such an item across providers is never meaningful anyway. Used, together
	// with a source's identity.namespace, to key a row by content location
	// instead of by acquisition revision metadata (ID/Revision), so a
	// namespace-scoped source's rows survive a connection or provider change.
	// Bucket prefixes are literal: suffixes retain every slash. Use a trailing
	// slash in a directory prefix to produce directory-relative keys.
	RelativeKey string
	// RelativeKeySet distinguishes an explicit empty bucket-prefix suffix from
	// an older checkpoint or a connector that uses its native ID as the key.
	RelativeKeySet bool `json:",omitempty"`
	Size           int64
	Metadata       map[string]any
	ObjectIndex    int
}
type DiagnosticSource struct{ Key, SourceKind, Revision string }
type Diagnostic struct {
	Level, Code, Detail string
	Source              *DiagnosticSource
}

// MicrosoftGraphReference identifies private staged topology, never a cursor or grant.
type MicrosoftGraphReference struct {
	Generation string
	Prior      string
}

type Inventory struct {
	MicrosoftGraph *MicrosoftGraphReference `json:",omitempty"`
	Coverage       *CoverageReport          `json:",omitempty"`
	ProviderState  map[string]string        `json:",omitempty"`
	SourceRevision string
	// AdditiveOnly permits proven additions/updates while forbidding removals.
	// Samples and retries must never set this acquisition-only flag.
	AdditiveOnly  bool `json:",omitempty"`
	Authoritative bool
	Objects       []Item
	Diagnostics   []Diagnostic
	BatchObjects  int
	BatchBytes    int64
}
type Input struct {
	Item
	Bytes     []byte
	ReadError error
}
type Connector interface {
	ValidateInventory(context.Context, Request, Inventory) error
	Enumerate(context.Context, Request) (Inventory, error)
	Read(context.Context, Request, Item) ([]byte, error)
	CheckAccess(context.Context, Request, Item) error
	ValidateAbsentSources(context.Context, Request, []string) error
}

// ParentChangeError means the provider no longer returned the pinned parent
// version. It preserves the underlying read failure. A missing parent still
// requires a complete listing to distinguish scope changes from access failures.
type ParentChangeError struct {
	cause           error
	account, parent string
}

// SelectionKey identifies the account and parent for a later audit of
// this acquisition. Callers may checkpoint it with the private manifest.
// It is not a grant and must never be used to authorize a document.
func (e *ParentChangeError) SelectionKey() string {
	if e == nil || e.account == "" || !googleFileID(e.parent) {
		return ""
	}
	return gmailSelectionKey(e.account, e.parent)
}

func gmailSelectionKey(account, parent string) string {
	return acquisitionKey(refKey("gmail-selection/v1", account, parent))
}

// SelectionChangeError is returned only after validating the account and all
// required identities against a complete, current listing. Its error text carries
// no account or message IDs. It does not authorize the old publication.
type SelectionChangeError struct {
	missing map[string]struct{}
}

func (*SelectionChangeError) Error() string { return ErrSourceSelectionChanged.Error() }
func (*SelectionChangeError) Unwrap() error { return ErrSourceSelectionChanged }

// Confirms reports whether this exact parent is absent from that account's
// selection. Another message disappearing cannot explain this read failure.
func (e *SelectionChangeError) Confirms(change *ParentChangeError) bool {
	return e.ConfirmsKey(change.SelectionKey())
}

// ConfirmsKey checks a previously observed ParentChangeError.SelectionKey
// after redelivery. A missing or unrecognized key is never evidence of removal.
func (e *SelectionChangeError) ConfirmsKey(key string) bool {
	if e == nil || key == "" {
		return false
	}
	_, ok := e.missing[key]
	return ok
}

func (e *ParentChangeError) Error() string { return e.cause.Error() }
func (e *ParentChangeError) Unwrap() error { return e.cause }

type RevisionChangedError struct{ Expected, Actual string }

func (e *RevisionChangedError) Error() string {
	return fmt.Sprintf("source revision changed while reading: enumerated %q, read %q", e.Expected, e.Actual)
}

type restartRequiredError struct{ cause error }

func (e *restartRequiredError) Error() string {
	return e.cause.Error() + "; restart the sync with a fresh inventory"
}
func (e *restartRequiredError) Unwrap() error { return e.cause }

func decodeSourceConfig[T any](raw SourceConfig) (T, error) {
	var out T
	if len(raw) == 0 || string(raw) == "null" {
		return out, fmt.Errorf("%w: source config required", ErrInvalidInput)
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("%w: source config: %v", ErrInvalidInput, err)
	}
	return out, nil
}
func exactSourceKeySet(keys []string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, key := range keys {
		out[key] = struct{}{}
	}
	return out
}
func sourceObjectRetryKey(o Item) string {
	if o.SourceKind == ProviderGoogleDrive || o.SourceKind == ProviderGoogleWorkspace || o.SourceKind == ProviderMicrosoft365 {
		return o.ID
	}
	return o.Path
}
func configString(m map[string]any, key string) string { v, _ := m[key].(string); return v }
func cloneSourceMetadata(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = v
	}
	return out
}
func sourceObjectAllowed(key string, suffixes, patterns, exclude []string) bool {
	base := filepath.Base(key)
	suffixOK := len(suffixes) == 0
	for _, suffix := range suffixes {
		if strings.HasSuffix(strings.ToLower(base), strings.ToLower(strings.TrimSpace(suffix))) {
			suffixOK = true
		}
	}
	match := func(patterns []string, defaultValue bool) bool {
		has := false
		for _, p := range patterns {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			has = true
			for _, s := range []string{key, base} {
				if p == s {
					return true
				}
				if ok, _ := filepath.Match(p, s); ok {
					return true
				}
				if wildcardMatch(p, s) {
					return true
				}
			}
		}
		return !has && defaultValue
	}
	return suffixOK && match(patterns, true) && !match(exclude, false)
}
func wildcardMatch(pattern, value string) bool {
	p, v, star, mark := 0, 0, -1, 0
	for v < len(value) {
		if p < len(pattern) && (pattern[p] == '?' || pattern[p] == value[v]) {
			p++
			v++
		} else if p < len(pattern) && pattern[p] == '*' {
			star = p
			p++
			mark = v
		} else if star >= 0 {
			p = star + 1
			mark++
			v = mark
		} else {
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}
func readBounded(r io.Reader) ([]byte, error) {
	b, e := io.ReadAll(io.LimitReader(r, maxImportSourceObjectBytes+1))
	if e != nil {
		return nil, e
	}
	if len(b) > maxImportSourceObjectBytes {
		return nil, ErrSourceByteLimit
	}
	return b, nil
}

func inputFromObject(o Item) Input { return Input{Item: o} }
