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
	"encoding/json"
	"reflect"
)

// Catalog describes search bindings, not credentials or authority. An endpoint
// is an ordinary Antfly API base URL. Hosted adapters may use an origin-pinned
// relative reference; standalone catalogs use an absolute endpoint.
type Catalog struct {
	Version    int       `json:"version"`
	Endpoint   string    `json:"endpoint"`
	Sources    []Binding `json:"sources"`
	Principals []string  `json:"principals"`
}
type Binding struct {
	Provider string `json:"provider,omitempty"`
	LastSync int64  `json:"last_sync,omitempty"`
	// A safe machine code reports synchronization trouble without withdrawing an
	// otherwise valid retained publication or exposing provider error prose.
	SyncErrorCode string `json:"sync_error_code,omitempty"`

	AcquisitionID     string                `json:"acquisition_id,omitempty"`
	Knowledge         *KnowledgeDeclaration `json:"knowledge,omitempty"`
	SearchVersion     int                   `json:"search_version,omitempty"`
	Artifacts         []ArtifactBinding     `json:"artifacts,omitempty"`
	Fields            *DocumentFields       `json:"fields,omitempty"`
	Streams           []SearchStream        `json:"streams,omitempty"`
	Publication       string                `json:"publication,omitempty"`
	DocumentVersion   int                   `json:"document_version,omitempty"`
	PublishedRevision string                `json:"published_revision,omitempty"`
	ID                string                `json:"id"`
	RowSourceID       string                `json:"row_source_id,omitempty"`
	Alias             string                `json:"alias"`
	Table             string                `json:"table"`
	DocumentField     string                `json:"document_field,omitempty"`
	Filter            json.RawMessage       `json:"filter"`
	Status            string                `json:"status"`
	AccessID          string                `json:"access_id,omitempty"`
	ValidUntil        *int64                `json:"valid_until,omitempty"`
}

// RecordSourceID is the physical row scope of the published generation.
func (b Binding) RecordSourceID() string {
	if b.RowSourceID != "" {
		return b.RowSourceID
	}
	return b.ID
}

func SourceFilter(id string) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{"conjuncts": []any{map[string]any{"equals": id, "field": "source_id"}, map[string]any{"equals": "source_item", "field": "doc_type"}}})
	return raw
}

// SameRecordLayout prevents a retained publication from advertising a row
// format that its inventory has not completely published yet.
func (b Binding) SameRecordLayout(other Binding) bool {
	return b.DocumentVersion == other.DocumentVersion && b.DocumentField == other.DocumentField && reflect.DeepEqual(b.Fields, other.Fields)
}
