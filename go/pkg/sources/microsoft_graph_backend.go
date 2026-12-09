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

package sources

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
)

type microsoftDeltaStore interface {
	load(context.Context, microsoftGraphScope, []byte, string) (microsoftInventoryScan, string, bool, error)
	stage(context.Context, microsoftGraphScope, []byte, microsoftInventoryScan, string) (string, error)
}

func (r *microsoftDeltaRuntime) promote(ctx context.Context, scope microsoftGraphScope, key []byte, generation, prior, publication string, verify func(context.Context, string, string) error) error {
	store, ok := r.store.(interface {
		promote(context.Context, microsoftGraphScope, []byte, string, string, string, func(context.Context, string, string) error) error
	})
	if !ok {
		return errMicrosoftGraphState
	}
	return store.promote(ctx, scope, key, generation, prior, publication, verify)
}

// Fingerprint identifies the authenticated scope for trusted storage indexes.
// It contains no key or cursor and is not publication authority.
func (scope MicrosoftGraphScope) Fingerprint() (string, error) {
	aad, err := microsoftGraphAAD(scope)
	if err != nil {
		return "", err
	}
	return microsoftGraphHash(aad), nil
}

// MicrosoftGraphRecord is an opaque private encrypted envelope plus metadata
// derived from its authenticated contents. It is never a search/API document.
type MicrosoftGraphRecord struct {
	Payload                               []byte
	Generation, Prior, Scope, Publication string
	// ItemCount counts drive-wide topology nodes, not searchable documents.
	ItemCount int
}

// MicrosoftGraphRecords includes the actual accepted generation even if its
// publication proof is missing. In that case Accepted must be empty so the
// connector obtains a full baseline while retaining a replacement CAS fence.
type MicrosoftGraphRecords struct {
	CurrentGeneration string
	Accepted, Staged  []byte
}

// MicrosoftGraphBackend is a trusted shared-storage boundary. Load must scope
// rows to the current source/acquisition and return Accepted only with matching
// complete-publication proof. Stage must recheck admission and atomically compare
// Prior against the accepted generation. Staging must never promote a cursor.
// The host commits promotion inside its own guarded complete activation.
type MicrosoftGraphBackend interface {
	Load(context.Context) (MicrosoftGraphRecords, error)
	Stage(context.Context, MicrosoftGraphRecord) error
}

// MicrosoftGraphOptions contains trusted host context for a single acquisition.
type MicrosoftGraphOptions struct {
	SourceID, Acquisition, Connection string
	Publication                       string
	ForceBaseline                     bool
	Key                               []byte                `json:"-"`
	Backend                           MicrosoftGraphBackend `json:"-"`
}

// MicrosoftResyncReason identifies why an accepted incremental graph needs a
// fresh baseline. It contains no cursor, provider prose or document identity.
type MicrosoftResyncReason string

const (
	MicrosoftResyncCursorExpired MicrosoftResyncReason = "cursor_expired"
	MicrosoftResyncTopologyLimit MicrosoftResyncReason = "topology_limit"
)

type microsoftSharedGraphStore struct {
	backend        MicrosoftGraphBackend
	discardPending bool // Explicit restart obtains a new authoritative baseline.
}

func graphRecordMetadata(state microsoftGraphFile, scope microsoftGraphScope, key []byte) (MicrosoftGraphRecord, error) {
	aad, err := microsoftGraphAAD(scope)
	if err != nil || state.Scope != microsoftGraphHash(aad) {
		return MicrosoftGraphRecord{}, errMicrosoftGraphState
	}
	graph, err := openMicrosoftGraph(scope, state.Ciphertext, key)
	if err != nil {
		return MicrosoftGraphRecord{}, err
	}
	state.MAC = state.signature(key)
	payload, err := json.Marshal(state)
	if err != nil || len(payload) > microsoftGraphFileLimit {
		return MicrosoftGraphRecord{}, errMicrosoftGraphState
	}
	return MicrosoftGraphRecord{Payload: payload, Generation: state.Generation, Prior: state.Prior, Scope: state.Scope, Publication: state.Publication, ItemCount: len(graph.Items)}, nil
}
func parseGraphRecord(raw, key []byte) (microsoftGraphFile, error) {
	if len(raw) == 0 || len(raw) > microsoftGraphFileLimit {
		return microsoftGraphFile{}, errMicrosoftGraphState
	}
	return decodeMicrosoftGraphRecord(bytes.NewReader(raw), key)
}
func (s microsoftSharedGraphStore) load(ctx context.Context, scope microsoftGraphScope, key []byte, publication string) (microsoftInventoryScan, string, bool, error) {
	records, err := s.backend.Load(ctx)
	if err != nil {
		return microsoftInventoryScan{}, "", false, err
	}
	if records.CurrentGeneration != "" && !microsoftGraphRef(records.CurrentGeneration) {
		return microsoftInventoryScan{}, "", false, errMicrosoftGraphState
	}
	if publication == "" || len(records.Accepted) == 0 {
		return microsoftInventoryScan{}, records.CurrentGeneration, false, nil
	}
	state, err := parseGraphRecord(records.Accepted, key)
	if err != nil {
		return microsoftInventoryScan{}, "", false, err
	}
	if state.Generation != records.CurrentGeneration || state.Publication == "" {
		return microsoftInventoryScan{}, "", false, errMicrosoftGraphState
	}
	aad, err := microsoftGraphAAD(scope)
	if err != nil {
		return microsoftInventoryScan{}, "", false, err
	}
	if state.Scope != microsoftGraphHash(aad) || publication == "" || state.Publication != publication {
		return microsoftInventoryScan{}, records.CurrentGeneration, false, nil
	}
	graph, err := openMicrosoftGraph(scope, state.Ciphertext, key)
	return graph, state.Generation, err == nil, err
}
func (s microsoftSharedGraphStore) stage(ctx context.Context, scope microsoftGraphScope, key []byte, scan microsoftInventoryScan, prior string) (string, error) {
	sealed, err := sealMicrosoftGraph(scope, scan, key)
	if err != nil {
		return "", err
	}
	records, err := s.backend.Load(ctx)
	if err != nil {
		return "", err
	}
	if records.CurrentGeneration != prior || (prior != "" && !microsoftGraphRef(prior)) {
		return "", errMicrosoftGraphState
	}
	aad, _ := microsoftGraphAAD(scope)
	scopeHash := microsoftGraphHash(aad)
	state := microsoftGraphFile{Version: 1, Scope: scopeHash, Generation: microsoftGraphHash(sealed), Prior: prior, Ciphertext: sealed}
	if len(records.Staged) > 0 && !s.discardPending {
		pending, err := parseGraphRecord(records.Staged, key)
		if err != nil {
			return "", err
		}
		if pending.Publication != "" {
			return "", errMicrosoftGraphState
		}
		if pending.Scope == scopeHash && pending.Prior == prior {
			existing, err := openMicrosoftGraph(scope, pending.Ciphertext, key)
			if err != nil {
				return "", err
			}
			if sameMicrosoftGraphTopology(existing, scan) {
				state = pending
			}
		}
	}
	record, err := graphRecordMetadata(state, scope, key)
	if err != nil {
		return "", err
	}
	// Even an idempotent retry rechecks the host's admission/CAS at write time.
	if err := s.backend.Stage(ctx, record); err != nil {
		return "", err
	}
	return record.Generation, nil
}

// ConfigureMicrosoftGraph opts a trusted host into shared incremental storage.
// Source/account/destination context comes from the host and verified connector;
// the caller must not populate options from untrusted source JSON.
func (c *CollaborationConnector) ConfigureMicrosoftGraph(ctx context.Context, r Request, options MicrosoftGraphOptions) error {
	c.microsoftDelta = nil
	if c.ProviderName != ProviderMicrosoft365 || options.Backend == nil || len(options.Key) != 32 || r.SourceNamespace != "job/"+options.SourceID || r.Mode != ImportModeSource || r.Preview || len(r.RetrySourceKeys) > 0 {
		return ErrInvalidInput
	}
	config, err := decodeSourceConfig[CollaborationConfig](r.Config)
	if err != nil {
		return err
	}
	if validateMicrosoftConfig(config) != nil || config.MaxObjects != 0 {
		return ErrInvalidInput
	}
	token, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return err
	}
	scope := microsoftGraphScope{SourceID: options.SourceID, Acquisition: options.Acquisition, Connection: options.Connection, TenantID: token.TenantID, ObjectID: token.ObjectID, GraphBase: c.microsoftGraphBase(), DriveID: config.DriveID, RootID: config.FolderItemID}
	if !scope.valid() {
		return ErrInvalidInput
	}
	store := microsoftSharedGraphStore{backend: options.Backend, discardPending: options.ForceBaseline}
	key := append([]byte(nil), options.Key...)
	publication := options.Publication
	if options.ForceBaseline {
		publication = ""
	}
	graph, prior, found, err := store.load(ctx, scope, key, publication)
	if err != nil {
		return err
	}
	runtime := &microsoftDeltaRuntime{selection: microsoftDeltaSelection(config), scope: scope, store: store, key: key, prior: prior}
	if found {
		runtime.baseline = &graph
	}
	c.microsoftDelta = runtime
	return nil
}

// InspectMicrosoftGraphRecord validates the encrypted record and derives its
// metadata without exposing topology/cursor contents. It grants no authority.
func InspectMicrosoftGraphRecord(scope MicrosoftGraphScope, key, payload []byte) (MicrosoftGraphRecord, error) {
	state, err := parseGraphRecord(payload, key)
	if err != nil {
		return MicrosoftGraphRecord{}, err
	}
	return graphRecordMetadata(state, scope, key)
}

// BindMicrosoftGraphPublication prepares an authenticated accepted envelope; it
// does not commit storage or establish publication authority. The host must bind
// the exact staged reference and current source scope inside complete activation.
func BindMicrosoftGraphPublication(scope MicrosoftGraphScope, key, staged []byte, ref MicrosoftGraphReference, publication string) (MicrosoftGraphRecord, error) {
	if publication == "" || len(publication) > 512 || strings.ContainsAny(publication, "\r\n") {
		return MicrosoftGraphRecord{}, errMicrosoftGraphState
	}
	state, err := parseGraphRecord(staged, key)
	if err != nil {
		return MicrosoftGraphRecord{}, err
	}
	if state.Generation != ref.Generation || state.Prior != ref.Prior || (state.Publication != "" && state.Publication != publication) {
		return MicrosoftGraphRecord{}, errMicrosoftGraphState
	}
	state.Publication = publication
	return graphRecordMetadata(state, scope, key)
}
