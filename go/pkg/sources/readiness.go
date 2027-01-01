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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// QueryDocumentFields covers the complete canonical metadata and the content
// digest. Returning the original text again is unnecessary for readiness.
func QueryDocumentFields() []string {
	return []string{"schema_version", "source", "content.mime_type", "content.resource", "permissions", "metadata"}
}

func projectionDigest(doc Document) ([32]byte, error) {
	doc.Content = ""
	raw, err := json.Marshal(doc)
	if err != nil {
		return [32]byte{}, err
	}
	var canonical any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err = decoder.Decode(&canonical); err != nil {
		return [32]byte{}, err
	}
	raw, err = json.Marshal(canonical)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// A row's visibility label is part of a hosted publication proof. A proof
// for the same bytes with a different exclusion cannot authorize activation.
// Keep hashes for existing, unlabeled rows compatible with older checkpoints.
func rowProjectionDigest(doc Document, pendingFor string) ([32]byte, error) {
	digest, err := projectionDigest(doc)
	if err != nil || pendingFor == "" {
		return digest, err
	}
	if !canonicalID(pendingFor) {
		return [32]byte{}, fmt.Errorf("invalid source publication label")
	}
	return sha256.Sum256(append(digest[:], pendingFor...)), nil
}

// Scoped source writers also verify the outer ownership/filtering projection.
func sourceRowFields() []string {
	return append(QueryDocumentFields(), "id", "source_id", "doc_type", PendingForField)
}
func sourceRowMatches(hit syncHit, sourceID string) bool {
	return hit.Source.ID == hit.ID && hit.Source.SourceID == sourceID && hit.Source.DocType == "source_item"
}

// WaitForDocuments is the common publication barrier for hosted and standalone
// writers. A provider revision alone cannot identify a normalized record: its
// URI, path, sharing, connection metadata or normalization may have changed.
func WaitForDocuments(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, documents map[string]Document) error {
	if len(documents) == 0 {
		return nil
	}
	if len(documents) > 1000 {
		return fmt.Errorf("canonical readiness batch exceeds 1000 records")
	}
	keys := make([]string, 0, len(documents))
	expected := make(map[string][32]byte, len(documents))
	for id, doc := range documents {
		if id == "" || doc.URI == "" || doc.Path == "" || doc.Revision == "" {
			return fmt.Errorf("invalid canonical source readiness record")
		}
		if err := validateDocumentContent(doc); err != nil {
			return err
		}
		digest, err := projectionDigest(doc)
		if err != nil {
			return err
		}
		expected[id] = digest
		keys = append(keys, id)
	}
	sort.Strings(keys)
	return waitForProjections(ctx, query, table, keys, expected, "")
}

func waitForProjections(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, keys []string, expected map[string][32]byte, sourceID string) error {
	fields := QueryDocumentFields()
	if sourceID != "" {
		fields = sourceRowFields()
	}
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	limit := min(64, len(keys))
	for {
		// A stale response needs a new read. Only the learned batch size
		// survives this poll, never its retained snapshot.
		page := idReadPages{ids: keys, limit: limit}
		// Each page contains unique hits from its own disjoint set of keys.
		remaining := make([]string, 0)
		for len(page.ids) > 0 {
			batch, hits, err := page.next(wait, query, table, fields)
			if err != nil {
				return err
			}
			matches := make(map[string]bool, len(hits))
			for _, hit := range hits {
				got, err := rowProjectionDigest(hit.Source.Document, hit.Source.PendingFor)
				if err != nil {
					return err
				}
				matches[hit.ID] = got == expected[hit.ID] && (sourceID == "" || sourceRowMatches(hit, sourceID))
			}
			for _, id := range batch {
				if !matches[id] {
					remaining = append(remaining, id)
				}
			}
		}
		if len(remaining) == 0 {
			return wait.Err()
		}
		keys = remaining
		limit = page.limit
		if err := waitForProjectionPoll(wait); err != nil {
			return fmt.Errorf("canonical source projection is not query-visible: %w", err)
		}
	}
}
