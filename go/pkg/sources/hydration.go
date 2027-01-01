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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"time"
)

// Normalized content is private and content addressed. SQL/page checkpoints keep
// references and item metadata only; hosted runtimes use private object storage.
const MaxAcquisitionContentBytes = 64 << 20
const PreviewItemLimit = 9 // one parent plus at most eight attachment samples

type AcquisitionContentStore interface {
	Load(context.Context, string) ([]byte, bool, error)
	Save(context.Context, string, []byte) error
}

type FileAcquisitionContentStore struct{ Directory string }

func ValidContentRef(ref string) bool {
	if len(ref) != 64 {
		return false
	}
	_, err := hex.DecodeString(ref)
	return err == nil
}
func (s *FileAcquisitionContentStore) Load(_ context.Context, ref string) ([]byte, bool, error) {
	if !ValidContentRef(ref) {
		return nil, false, ErrInvalidInput
	}
	f, err := os.Open(filepath.Join(s.Directory, acquisitionKey(ref)+".json"))
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxAcquisitionContentBytes+1))
	if err != nil {
		return nil, false, err
	}
	if len(b) > MaxAcquisitionContentBytes {
		return nil, false, ErrInvalidInput
	}
	return b, true, nil
}
func (s *FileAcquisitionContentStore) Save(ctx context.Context, ref string, data []byte) error {
	sum := sha256.Sum256(data)
	if !ValidContentRef(ref) || hex.EncodeToString(sum[:]) != ref || len(data) > MaxAcquisitionContentBytes {
		return ErrInvalidInput
	}
	return writeAcquisitionBytes(s.Directory, ref, data)
}
func (s *FileAcquisitionContentStore) Prune(items []Item) error {
	keep := map[string]bool{}
	for _, item := range items {
		keep[acquisitionKey(item.ContentRef)] = true
	}
	files, err := os.ReadDir(s.Directory)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, file := range files {
		name := file.Name()
		if !file.IsDir() && len(name) == 69 && name[64:] == ".json" && ValidContentRef(name[:64]) && !keep[name[:64]] {
			if err := os.Remove(filepath.Join(s.Directory, name)); err != nil {
				return err
			}
		}
	}
	return nil
}

type hydrationEnvelope struct {
	Version                        int
	Namespace, Selection, Provider string
	Inputs                         []Input
}
type hydrationCheckpoint struct {
	Version   int
	Selection string
	Items     []Item
}

// Attachments inherit parent metadata (including the entire attachment list).
// Encode those fields once while preserving the exact public item metadata.
type directCheckpointItem struct {
	Item
	Scope     string   `json:",omitempty"`
	Inherited []string `json:",omitempty"`
}

func saveDirectCheckpoint(ctx context.Context, cache AcquisitionCache, key string, inputs []Input) error {
	data := []byte{'['}
	parent := inputs[0].Metadata
	for i, input := range inputs {
		row := directCheckpointItem{Item: input.Item}
		if i == 0 {
			row.Scope = key
		}
		if i > 0 {
			row.Metadata = cloneSourceMetadata(row.Metadata)
			for name, v := range row.Metadata {
				if pv, ok := parent[name]; ok && reflect.DeepEqual(pv, v) {
					row.Inherited = append(row.Inherited, name)
					delete(row.Metadata, name)
				}
			}
			sort.Strings(row.Inherited)
			data = append(data, ',')
		}
		raw, err := json.Marshal(row)
		if err != nil {
			return err
		}
		// The checkpoint is optional. Keep the live inventory when its metadata
		// alone exceeds the storage page limit.
		if len(data)+len(raw)+1 > maxImportSourceObjectBytes {
			return nil
		}
		data = append(data, raw...)
	}
	return cache.Save(ctx, key, append(data, ']'))
}

func directCheckpointItems(key string, data []byte) ([]Item, error) {
	var rows []directCheckpointItem
	if json.Unmarshal(data, &rows) != nil || len(rows) == 0 || len(rows) > 1001 || rows[0].Scope != key {
		return nil, ErrInvalidInput
	}
	items := make([]Item, len(rows))
	for i, row := range rows {
		for _, name := range row.Inherited {
			v, ok := rows[0].Metadata[name]
			if i == 0 || !ok || row.Metadata == nil {
				return nil, ErrInvalidInput
			}
			row.Metadata[name] = v
		}
		items[i] = row.Item
	}
	return items, nil
}

func (c *CollaborationConnector) hydrationSelection(r Request) string {
	version := c.ExtractorVersion
	if c.NativeAttachments {
		version = "native-attachments-v4"
	}
	if version == "" {
		version = "attachment-text-v4"
		if c.ProviderName == ProviderMicrosoft365 {
			version = defaultMicrosoftTextVersion
		}
	}
	return acquisitionKey(c.ProviderName + "\x00" + workspaceSelectionKey(r) + "\x00" + version)
}
func (c *CollaborationConnector) hydrationKey(r Request, ref collaborationRef) string {
	ref.Attachment = ""
	b, _ := json.Marshal(ref)
	return "hydrated/" + c.hydrationSelection(r) + "/" + acquisitionKey(string(b))
}
func (c *CollaborationConnector) hydrate(ctx context.Context, r Request, config CollaborationConfig, ref collaborationRef, message *slackMessage) ([]Input, error) {
	key := c.hydrationKey(r, ref)
	// Drive and Microsoft have separate inventory paths. Here every direct
	// collaboration read reopens the provider and verifies the pinned revision.
	direct := !r.Preview && c.ContentStore == nil && c.Cache != nil && (c.Extractor == nil || c.ExtractorVersion != "")
	if direct {
		key = "direct/v2/" + key
		if config.Resource == "calendar" {
			key += "/" + acquisitionKey(c.calendarRoles[ref.Container])
		}
	}

	reuse := func(items []Item) ([]Input, error) {
		if config.checkGmailReuse {
			if _, err := c.gmailDeltaLabels(ctx, ref); err != nil {
				return nil, err
			}
		}
		return checkpointInputs(items), nil
	}
	if (!r.Preview && c.ContentStore != nil) || (r.Preview && c.previewSelection == c.hydrationSelection(r)) {
		if items, ok := c.hydratedItems[key]; ok {
			return reuse(items)
		}
	}
	if !r.Preview && (direct || c.ContentStore != nil) && c.Cache != nil {
		raw, found, err := c.Cache.Load(ctx, key)
		if err != nil {
			return nil, err
		}
		if found {
			var checkpoint hydrationCheckpoint
			if direct {
				checkpoint.Items, err = directCheckpointItems(key, raw)
				if err != nil {
					return nil, err
				}
			} else if json.Unmarshal(raw, &checkpoint) != nil || checkpoint.Version != 1 || checkpoint.Selection != c.hydrationSelection(r) || len(checkpoint.Items) == 0 || len(checkpoint.Items) > 1001 {
				return nil, ErrInvalidInput
			}
			for _, item := range checkpoint.Items {
				validRef := ValidContentRef(item.ContentRef) || (c.NativeAttachments && UsesNativeResource(Source{}, item) && item.ContentRef == "")
				if direct {
					validRef = item.ContentRef == ""
				}
				if !ownedID(item.ID, r.SourceNamespace) || !validRef || item.Revision == "" || item.Size < 0 || item.Size > maxImportSourceObjectBytes {
					return nil, ErrInvalidInput
				}
			}
			if !direct {
				c.rememberHydration(key, checkpoint.Items)
			}
			return reuse(checkpoint.Items)
		}
	}
	var m collaborationMaterial
	var err error
	if message != nil && message.hasBody {
		m, err = c.slackMaterial(ctx, config, ref, *message)
	} else {
		m, err = c.load(ctx, config, ref)
	}
	if err != nil {
		return nil, err
	}
	inputs, err := c.materialItems(ctx, r, config, ref, m)
	if err != nil {
		return nil, err
	}
	if r.Preview {
		if c.previewInputs == nil {
			c.previewInputs = map[string]Input{}
		}
		for _, input := range inputs {
			if len(c.previewInputs) >= PreviewItemLimit {
				break
			}
			c.previewInputs[input.ID] = input
		}
		items := make([]Item, len(inputs))
		for i, input := range inputs {
			items[i] = input.Item
		}
		c.rememberHydration(key, items)
		return inputs, nil
	}
	if direct {
		if err := saveDirectCheckpoint(ctx, c.Cache, key, inputs); err != nil {
			return nil, err
		}
	}
	if c.ContentStore == nil {
		return inputs, nil
	}
	if c.Extractor != nil && c.ExtractorVersion == "" {
		return nil, fmt.Errorf("%w: cached custom extractors require a version", ErrInvalidInput)
	}
	// Canonical text may participate in the existing resumable acquisition
	// checkpoint. Original media never enters that durable payload: its proxy
	// always reacquires and verifies the provider representation on delivery.
	retained := inputs
	if c.NativeAttachments {
		retained = nil
		for _, input := range inputs {
			if !UsesNativeResource(Source{}, input.Item) {
				retained = append(retained, input)
			}
		}
	}
	payload, err := json.Marshal(hydrationEnvelope{Version: 1, Namespace: r.SourceNamespace, Selection: c.hydrationSelection(r), Provider: c.ProviderName, Inputs: retained})
	if err != nil {
		return nil, err
	}
	if len(payload) > MaxAcquisitionContentBytes {
		return nil, fmt.Errorf("normalized acquisition exceeds content budget")
	}
	sum := sha256.Sum256(payload)
	contentRef := hex.EncodeToString(sum[:])
	if err := c.ContentStore.Save(ctx, contentRef, payload); err != nil {
		return nil, err
	}
	checkpoint := hydrationCheckpoint{Version: 1, Selection: c.hydrationSelection(r)}
	for i := range inputs {
		if !c.NativeAttachments || !UsesNativeResource(Source{}, inputs[i].Item) {
			inputs[i].ContentRef = contentRef
		}
		checkpoint.Items = append(checkpoint.Items, inputs[i].Item)
	}
	c.rememberHydration(key, checkpoint.Items)
	if c.Cache != nil {
		metadata, _ := json.Marshal(checkpoint)
		if err := c.Cache.Save(ctx, key, metadata); err != nil {
			return nil, err
		}
	}
	return inputs, nil
}
func (c *CollaborationConnector) retainedInputs(ctx context.Context, r Request, ref string) ([]Input, bool, error) {
	if !ValidContentRef(ref) {
		return nil, false, ErrInvalidInput
	}
	scope := r.SourceNamespace + "/" + c.hydrationSelection(r)
	if c.retainedRef == ref && c.retainedScope == scope && c.retainedBundle != nil {
		return c.retainedBundle, true, nil
	}
	data, found, err := c.ContentStore.Load(ctx, ref)
	if err != nil || !found {
		return nil, found, err
	}
	sum := sha256.Sum256(data)
	if len(data) > MaxAcquisitionContentBytes || hex.EncodeToString(sum[:]) != ref {
		return nil, false, fmt.Errorf("acquisition content digest mismatch")
	}
	var envelope hydrationEnvelope
	if json.Unmarshal(data, &envelope) != nil || envelope.Version != 1 || envelope.Namespace != r.SourceNamespace || envelope.Selection != c.hydrationSelection(r) || envelope.Provider != c.ProviderName || len(envelope.Inputs) == 0 || len(envelope.Inputs) > 1001 {
		return nil, false, ErrInvalidInput
	}
	var total int
	for _, input := range envelope.Inputs {
		total += len(input.Bytes)
		if !ownedID(input.ID, r.SourceNamespace) || input.SourceKind != c.ProviderName || input.ReadError != nil || input.Size != int64(len(input.Bytes)) || total > maxImportSourceObjectBytes {
			return nil, false, ErrInvalidInput
		}
	}
	c.retainedScope = scope
	c.retainedRef = ref
	c.retainedBundle = envelope.Inputs
	return envelope.Inputs, true, nil
}

// A chat message inherits its channel/thread permissions. Reusing a pinned
// normalized snapshot does not need another rate-limited history request. Calendar
// events and independently authorized Drive files retain revision/access checks.
func (c *CollaborationConnector) authorizeRetained(ctx context.Context, config CollaborationConfig, ref collaborationRef, item Item) error {
	return c.authorizeCurrent(ctx, config, ref, item, true)
}
func (c *CollaborationConnector) authorizeCurrent(ctx context.Context, config CollaborationConfig, ref collaborationRef, item Item, pinRevision bool) error {
	defer c.beginDiscordReadPass()()
	if ref.Resource == "gmail" {
		if err := c.checkGmailContentAccess(ctx); err != nil {
			return err
		}
	}
	key := refKey(ref.Resource, ref.Container, "")
	if c.scopeChecks == nil {
		c.scopeChecks = map[string]time.Time{}
	}
	if time.Since(c.scopeChecks[key]) > c.accessCheckWindow() {
		if err := c.validateRef(ctx, config, ref); err != nil {
			return err
		}
		c.scopeChecks[key] = time.Now()
	}
	if c.observedScopes == nil {
		c.observedScopes = map[string]collaborationRef{}
	}
	c.observedScopes[key] = ref
	if ref.Resource == "calendar" {
		eventKey := "event/" + refKey(ref.Resource, ref.Container, ref.ID)
		eventKey += "/" + refKey(configString(item.Metadata, "status"), configString(item.Metadata, "recurring_event_id"), fmt.Sprint(item.Metadata["details_visible"]))
		if pinRevision {
			eventKey += "/" + configString(item.Metadata, "etag")
		}
		if time.Since(c.scopeChecks[eventKey]) > c.accessCheckWindow() {
			var event calendarEvent
			if err := c.get(ctx, "calendar", "/calendars/"+url.PathEscape(ref.Container)+"/events/"+url.PathEscape(ref.ID)+"?fields=id,etag,status,recurringEventId,visibility", &event); err != nil {
				return err
			}
			if event.ID != ref.ID {
				return ErrInvalidInput
			}
			// A deleted event cannot renew old details. A canceled
			// occurrence may only renew its own recurrence exception.
			if event.Status == "cancelled" && (event.RecurringEventID == "" ||
				configString(item.Metadata, "status") != "cancelled" ||
				configString(item.Metadata, "recurring_event_id") != event.RecurringEventID) {
				return fmt.Errorf("%w: Calendar event cancelled", ErrInvalidInput)
			}
			if pinRevision && event.ETag != configString(item.Metadata, "etag") {
				return &RevisionChangedError{Expected: configString(item.Metadata, "etag"), Actual: event.ETag}
			}
			limited, known := item.Metadata["details_visible"].(bool)
			if calendarPrivateVisibility(event.Visibility) && !calendarCanReadPrivateDetails(c.calendarRoles[ref.Container]) && (!known || limited) {
				return fmt.Errorf("%w: private Calendar event detail access revoked", ErrInvalidInput)
			}
			c.scopeChecks[eventKey] = time.Now()
		}
		if ref.Attachment != "" {
			version := ""
			if pinRevision {
				version = configString(item.Metadata, "drive_revision")
			}
			fileKey := "drive/" + ref.Attachment + "/" + version
			if time.Since(c.scopeChecks[fileKey]) > c.accessCheckWindow() {
				if err := c.checkDriveContentAccess(ctx, ref.Attachment, version); err != nil {
					return err
				}
				c.scopeChecks[fileKey] = time.Now()
			}
		}
	}
	return nil
}

func checkpointInputs(items []Item) []Input {
	inputs := make([]Input, len(items))
	for i, item := range items {
		inputs[i] = Input{Item: item}
	}
	return inputs
}
func (c *CollaborationConnector) rememberHydration(key string, items []Item) {
	if c.hydratedItems == nil {
		c.hydratedItems = make(map[string][]Item)
	}
	c.hydratedItems[key] = items
}

func (c *CollaborationConnector) accessCheckWindow() time.Duration {
	if c.accessAuditWindow > 0 {
		return c.accessAuditWindow
	}
	return 30 * time.Second
}
