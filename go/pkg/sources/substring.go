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
	"fmt"
	"slices"
	"strings"
)

// SubstringSchemaPlan describes a table-level schema change. Schema is the
// complete proposed schema and is absent when the existing mapping suffices.
type SubstringSchemaPlan struct {
	ChangedFields             []string       `json:"changed_fields"`
	FullTextRebuildCandidates []string       `json:"full_text_rebuild_candidates,omitempty"`
	Schema                    map[string]any `json:"schema,omitempty"`
}

// PlanSubstringSchema preserves existing lexical analyzers and unrelated
// declarations. Work on a deep copy so preview and failed plans are read-only.
func PlanSubstringSchema(schema map[string]any, fields []string) (SubstringSchemaPlan, error) {
	plan := SubstringSchemaPlan{ChangedFields: []string{}}
	if err := ValidateProcessing(&ProcessingDeclaration{SubstringFields: fields}); err != nil {
		return plan, err
	}
	if len(fields) == 0 {
		return plan, nil
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		return plan, err
	}
	var next map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err = dec.Decode(&next); err != nil {
		return plan, err
	}
	docs, _ := next["document_schemas"].(map[string]any)
	if len(docs) == 0 {
		return plan, fmt.Errorf("substring indexing requires a declared document schema")
	}
	for _, field := range fields {
		changed := false
		for name, d := range docs {
			doc, _ := d.(map[string]any)
			root, _ := doc["schema"].(map[string]any)
			mod, err := addSubstringMapping(root, strings.Split(field, "."))
			if err != nil {
				return SubstringSchemaPlan{}, fmt.Errorf("document type %s field %s: %w", name, field, err)
			}
			changed = changed || mod
		}
		if changed {
			plan.ChangedFields = append(plan.ChangedFields, field)
		}
	}
	if len(plan.ChangedFields) > 0 {
		slices.Sort(plan.ChangedFields)
		plan.Schema = next
	}
	return plan, nil
}

func checkProjectionSchema(node map[string]any) error {
	if node["x-antfly-index"] == false {
		return fmt.Errorf("field excludes indexing")
	}
	for _, constraint := range []string{"$ref", "allOf", "oneOf", "anyOf", "if", "patternProperties"} {
		if _, ok := node[constraint]; ok {
			return fmt.Errorf("explicit mapping required for schema with %s", constraint)
		}
	}
	return nil
}

func addSubstringMapping(root map[string]any, path []string) (bool, error) {
	for i, key := range path {
		if root == nil || key == "" || root["type"] != "object" {
			return false, fmt.Errorf("expected an object with a named property")
		}
		if err := checkProjectionSchema(root); err != nil {
			return false, err
		}
		props, ok := root["properties"].(map[string]any)
		if !ok && root["properties"] != nil {
			return false, fmt.Errorf("invalid property map")
		}
		if props == nil {
			props = map[string]any{}
			root["properties"] = props
		}
		prop, exists := props[key]
		m, ok := prop.(map[string]any)
		if !exists {
			if root["additionalProperties"] != nil && root["additionalProperties"] != true {
				return false, fmt.Errorf("cannot extend restricted object")
			}
			kind := "string"
			if i < len(path)-1 {
				kind = "object"
			}
			m = map[string]any{"type": kind}
			props[key] = m
		} else if !ok {
			return false, fmt.Errorf("expected a property declaration")
		}
		if i < len(path)-1 {
			root = m
			continue
		}
		if err := checkProjectionSchema(m); err != nil {
			return false, err
		}
		if m["type"] != "string" {
			return false, fmt.Errorf("expected an indexable string")
		}
		if detail, ok := m["x-antfly-field"]; ok {
			cfg, ok := detail.(map[string]any)
			if !ok || cfg["type"] != "text" || m["x-antfly-types"] != nil {
				return false, fmt.Errorf("existing detailed mapping needs explicit migration")
			}
			for opt := range cfg {
				if opt != "type" && opt != "analyzer" {
					return false, fmt.Errorf("preserve detailed mapping option %s in an explicit migration", opt)
				}
			}
			if analyzer, ok := cfg["analyzer"]; ok {
				m["x-antfly-analyzer"] = analyzer
			}
			delete(m, "x-antfly-field")
		}
		types := []any{"text"}
		if existing, ok := m["x-antfly-types"]; ok {
			types, ok = existing.([]any)
			if !ok {
				return false, fmt.Errorf("invalid x-antfly-types")
			}
			if !slices.Contains(types, any("text")) {
				return false, fmt.Errorf("explicit lexical mapping required")
			}
			if slices.Contains(types, any("substring")) {
				return false, nil
			}
		}
		m["x-antfly-types"] = append(types, "substring")
		return true, nil
	}
	return false, fmt.Errorf("empty field path")
}

// FullTextRebuildCandidates lists existing full-text indexes to budget for
// when a table schema changes, including the server-managed default index.
// Antfly decides which physical generations it can reuse.
func FullTextRebuildCandidates(indexes []map[string]any) []string {
	names := []string{}
	for _, index := range indexes {
		cfg, _ := index["config"].(map[string]any)
		if cfg["type"] == "full_text" {
			if name, ok := cfg["name"].(string); ok {
				names = append(names, name)
			}
		}
	}
	slices.Sort(names)
	return names
}

func (p *Publisher) PreviewSubstringSchema(ctx context.Context, table string, fields []string) (SubstringSchemaPlan, error) {
	raw, err := p.call(ctx, "GET", tablePath(table), nil)
	if err != nil {
		return SubstringSchemaPlan{}, err
	}
	var tableInfo struct {
		Schema map[string]any `json:"schema"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err = dec.Decode(&tableInfo); err != nil {
		return SubstringSchemaPlan{}, err
	}
	plan, err := PlanSubstringSchema(tableInfo.Schema, fields)
	if err != nil {
		return SubstringSchemaPlan{}, err
	}
	if plan.Schema == nil {
		return plan, nil
	}
	raw, err = p.call(ctx, "GET", tablePath(table)+"/indexes", nil)
	if err != nil {
		return SubstringSchemaPlan{}, err
	}
	var indexes []map[string]any
	if err = json.Unmarshal(raw, &indexes); err != nil {
		return SubstringSchemaPlan{}, err
	}
	plan.FullTextRebuildCandidates = FullTextRebuildCandidates(indexes)
	return plan, nil
}
