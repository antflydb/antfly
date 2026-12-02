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
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"time"
)

func microsoftDeltaSelection(config CollaborationConfig) string {
	raw, _ := json.Marshal(config)
	return microsoftGraphHash(raw)
}

type microsoftDeltaRuntime struct {
	selection string
	scope     microsoftGraphScope
	store     microsoftDeltaStore
	key       []byte
	prior     string
	baseline  *microsoftInventoryScan
}

func (r *Runner) microsoftDeltaRuntime(ctx context.Context, source Source, connection Connection, c *CollaborationConnector) (*microsoftDeltaRuntime, error) {
	if r.MicrosoftGraphKey == nil {
		return nil, nil
	}
	config, err := decodeSourceConfig[CollaborationConfig](source.Config)
	if err != nil {
		return nil, err
	}
	if err := validateMicrosoftConfig(config); err != nil {
		return nil, err
	}
	snapshot, err := c.microsoftOperationSnapshot(ctx, config)
	if err != nil {
		return nil, err
	}
	identity, err := sourceAcquisitionIdentity(source, connection)
	if err != nil {
		return nil, err
	}
	raw, _ := json.Marshal([]string{identity, r.Profile.Endpoint, source.Table})
	scope := microsoftGraphScope{SourceID: source.ID, Acquisition: microsoftGraphHash(raw), Connection: microsoftGraphHash([]byte(source.Connection)), TenantID: snapshot.TenantID, ObjectID: snapshot.ObjectID, GraphBase: c.microsoftGraphBase(), DriveID: config.DriveID, RootID: config.FolderItemID}
	key, err := r.MicrosoftGraphKey(ctx, source)
	if err != nil || len(key) != 32 {
		return nil, errMicrosoftGraphState
	}
	return &microsoftDeltaRuntime{selection: microsoftDeltaSelection(config), scope: scope, store: microsoftFileGraphStore{Directory: filepath.Join(r.StateDir, "microsoft-graphs")}, key: key}, nil
}
func (r *Runner) microsoftGraphPublicationReference(source Source, connection Connection) (*MicrosoftGraphReference, error) {
	var state runState
	if loadJSON(filepath.Join(r.StateDir, source.ID+".json"), &state, 256<<20) != nil {
		return nil, errMicrosoftGraphState
	}
	hash, err := sourceConfigurationHash(source, connection)
	if err != nil {
		return nil, err
	}
	if state.Version != 1 || state.Endpoint != r.Profile.Endpoint || state.Table != source.Table || state.SourceID != source.ID || state.ConfigHash != hash {
		return nil, errMicrosoftGraphState
	}
	if state.Pending != nil || state.Published == nil || !state.Published.Authoritative || state.Published.AdditiveOnly {
		return nil, nil
	}
	ref := state.Published.MicrosoftGraph
	if ref == nil {
		return nil, nil
	}
	if !microsoftGraphRef(ref.Generation) || (ref.Prior != "" && !microsoftGraphRef(ref.Prior)) {
		return nil, errMicrosoftGraphState
	}
	copy := *ref
	return &copy, nil
}
func (r *Runner) verifyMicrosoftGraphPublication(source Source, connection Connection) func(context.Context, string, string) error {
	return func(ctx context.Context, generation, publication string) error {
		identity, err := sourceAcquisitionIdentity(source, connection)
		if err != nil {
			return err
		}
		var receipt completedPublication
		if loadJSON(filepath.Join(r.StateDir, source.ID+".publication.json"), &receipt, 1<<20) != nil || receipt.Identity != identity || receipt.Endpoint != r.Profile.Endpoint || receipt.Table != source.Table || receipt.SourceID != source.ID || receipt.Revision != publication || receipt.MicrosoftGraph == nil || receipt.MicrosoftGraph.Generation != generation {
			return errMicrosoftGraphState
		}
		ref, err := r.microsoftGraphPublicationReference(source, connection)
		if err != nil || ref == nil || *ref != *receipt.MicrosoftGraph {
			return errMicrosoftGraphState
		}
		records, err := (CatalogStore{Client: r.Publisher, Table: r.Profile.CatalogTable}).Read(ctx, []string{source.ID})
		if err != nil {
			return err
		}
		record, found := records[source.ID]
		if !found || record.Provider != ProviderMicrosoft365 || source.Permissions == nil || record.Permissions.Public != source.Permissions.Public || !slices.Equal(record.Permissions.Readers, source.Permissions.Readers) || record.PublishedRevision != publication || record.Source.ID != source.ID || record.Source.Table != source.Table || record.Source.Status != "searchable" || record.Source.ValidUntil == nil || *record.Source.ValidUntil <= time.Now().Unix() {
			return errMicrosoftGraphState
		}
		return nil
	}
}
func (r *Runner) prepareMicrosoftDelta(ctx context.Context, source Source, connection Connection, c *CollaborationConnector) (*microsoftDeltaRuntime, error) {
	runtime, err := r.microsoftDeltaRuntime(ctx, source, connection, c)
	if err != nil || runtime == nil {
		return runtime, err
	}
	var receipt completedPublication
	identity, err := sourceAcquisitionIdentity(source, connection)
	if err != nil {
		return nil, err
	}
	publication := ""
	var expected *MicrosoftGraphReference
	if loadJSON(filepath.Join(r.StateDir, source.ID+".publication.json"), &receipt, 1<<20) == nil && receipt.Identity == identity && receipt.Endpoint == r.Profile.Endpoint && receipt.Table == source.Table && receipt.SourceID == source.ID && receipt.MicrosoftGraph != nil {
		publication = receipt.Revision
		expected = receipt.MicrosoftGraph
	}
	graph, prior, found, err := runtime.store.load(ctx, runtime.scope, runtime.key, publication)
	if err != nil {
		return nil, err
	}
	if !found && expected != nil && !r.Restart {
		ref, stateErr := r.microsoftGraphPublicationReference(source, connection)
		if stateErr == nil && ref != nil && *ref == *expected {
			// Recovery may advance only against a currently accepted full publication.
			// Otherwise a fresh baseline replaces the candidate; expired receipts
			// must not prevent an unattended source from recovering.
			if runtime.promote(ctx, runtime.scope, runtime.key, ref.Generation, ref.Prior, receipt.Revision, r.verifyMicrosoftGraphPublication(source, connection)) == nil {
				graph, prior, found, err = runtime.store.load(ctx, runtime.scope, runtime.key, publication)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	runtime.prior = prior
	if found && expected != nil && prior == expected.Generation && !r.Restart {
		runtime.baseline = &graph
	}
	return runtime, nil
}
func (r *Runner) finishMicrosoftDelta(ctx context.Context, source Source, connection Connection, receipt completedPublication) error {
	connector, err := r.Factory(ctx, connection)
	if err != nil {
		return err
	}
	c, ok := connector.(*CollaborationConnector)
	if !ok {
		return errMicrosoftGraphState
	}
	runtime, err := r.microsoftDeltaRuntime(ctx, source, connection, c)
	if err != nil || runtime == nil {
		return errMicrosoftGraphState
	}
	ref := receipt.MicrosoftGraph
	return runtime.promote(ctx, runtime.scope, runtime.key, ref.Generation, ref.Prior, receipt.Revision, r.verifyMicrosoftGraphPublication(source, connection))
}
