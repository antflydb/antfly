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
	"strconv"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sources/management"
)

// SubstringSchemaPlan describes a table-level schema change. Schema is the
// complete proposed schema and is absent when the existing mapping suffices.
type SubstringSchemaPlan = management.SubstringSchemaPlan

// PlanSubstringSchema preserves existing lexical analyzers and unrelated
// declarations. Work on a deep copy so preview and failed plans are read-only.
func PlanSubstringSchema(schema map[string]any, fields []string) (SubstringSchemaPlan, error) {
	if err := ValidateProcessing(&ProcessingDeclaration{SubstringFields: fields}); err != nil {
		return SubstringSchemaPlan{}, err
	}
	return planSubstringSchema(schema, fields)
}

// Field lists are validated per source before planning a shared table.
func planSubstringSchema(schema map[string]any, fields []string) (SubstringSchemaPlan, error) {
	plan := SubstringSchemaPlan{ChangedFields: []string{}}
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
	return applySubstringFields(next, fields)
}

// applySubstringFields owns the decoded schema. Preview reuses the table GET's
// decoded tree so reconciliation takes a single pass through the response.
func applySubstringFields(next map[string]any, fields []string) (SubstringSchemaPlan, error) {
	plan := SubstringSchemaPlan{ChangedFields: []string{}}
	if len(fields) == 0 {
		return plan, nil
	}
	docs, _ := next["document_schemas"].(map[string]any)
	if len(docs) == 0 {
		return plan, fmt.Errorf("substring indexing requires a declared document schema")
	}
	templates, _ := next["dynamic_templates"].([]any)
	extension := schemaExtension{hasTemplates: len(templates) > 0, remaining: maxPublisherResponseBytes}
	for _, field := range fields {
		changed := false
		path := strings.Split(field, ".")
		for name, d := range docs {
			doc, _ := d.(map[string]any)
			root, _ := doc["schema"].(map[string]any)
			mod, err := extension.addSubstringMapping(root, path)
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
		// The public schema update endpoint assigns the next version.
		if raw, exists := next["version"]; exists {
			version, ok := raw.(json.Number)
			if !ok {
				return SubstringSchemaPlan{}, fmt.Errorf("table schema version must be an unsigned 32-bit integer")
			}
			n, err := strconv.ParseUint(version.String(), 10, 32)
			if err != nil {
				return SubstringSchemaPlan{}, fmt.Errorf("invalid table schema version: %w", err)
			}
			plan.IfMatch = fmt.Sprintf(`"schema-%d"`, n)
		}
		delete(next, "version")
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

// The server accepts a single concrete type plus null in either order.
func projectionType(node map[string]any) string {
	if name, ok := node["type"].(string); ok {
		return name
	}
	names, _ := node["type"].([]any)
	var kind string
	for _, name := range names {
		if name == "null" {
			continue
		}
		value, ok := name.(string)
		if !ok || kind != "" {
			return ""
		}
		kind = value
	}
	return kind
}

// One path can introduce several properties in every document type. Charge a
// lower bound on their serialized size before allocating them. A table schema
// larger than the publisher response budget cannot be read back for reconciliation.
type schemaExtension struct {
	hasTemplates bool
	remaining    int
}

func (e *schemaExtension) addSubstringMapping(root map[string]any, path []string) (bool, error) {
	dynamic := false
	for i, key := range path {
		// Document roots are objects. A nested schema may also declare its
		// children directly with properties, omitting the optional type.
		impliedObject := root["type"] == nil && (i == 0 || root["properties"] != nil)
		if root == nil || key == "" || !impliedObject && projectionType(root) != "object" {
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
		dynamic = dynamic || root["additionalProperties"] == true
		prop, exists := props[key]
		m, ok := prop.(map[string]any)
		if !exists {
			if e.hasTemplates {
				return false, fmt.Errorf("explicit mapping required for an undeclared field with dynamic templates")
			}
			for _, rule := range []string{"additionalProperties", "unevaluatedProperties"} {
				if root[rule] != nil && root[rule] != true {
					return false, fmt.Errorf("cannot extend object restricted by %s", rule)
				}
			}
			e.remaining -= len(key) + len(`"":{"type":"object"}`)
			if e.remaining < 0 {
				return false, fmt.Errorf("new schema properties exceed the table readback budget")
			}
			kind := "string"
			if i < len(path)-1 {
				kind = "object"
			}
			m = map[string]any{"type": kind}
			props[key] = m
			if kind == "string" && dynamic {
				// Open objects index dynamic strings in _all and emit a
				// keyword sibling for short values. Keep both query paths.
				if len(path) == 1 || key != "keyword" {
					m["x-antfly-types"] = []any{"text", "keyword"}
				}
				include, _ := root["x-antfly-include-in-all"].([]any)
				if !slices.Contains(include, any(key)) {
					root["x-antfly-include-in-all"] = append(include, key)
				}
			}
		} else if !ok {
			return false, fmt.Errorf("expected a property declaration")
		}
		if i < len(path)-1 {
			root = m
			continue
		}
		return addSubstringRepresentation(m)
	}
	return false, fmt.Errorf("empty field path")
}

func addSubstringRepresentation(m map[string]any) (bool, error) {
	if err := checkProjectionSchema(m); err != nil {
		return false, err
	}
	// The native mapper takes the physical options and analyzer from the
	// detailed mapping and the companion list from x-antfly-types.
	kind := projectionType(m)
	switch kind {
	case "string", "text", "html", "search_as_you_type", "substring":
	default:
		return false, fmt.Errorf("expected an indexable string")
	}
	if kind == "string" {
		kind = "text"
	}
	analyzer := m["x-antfly-analyzer"]
	if detail := m["x-antfly-field"]; detail != nil {
		cfg, ok := detail.(map[string]any)
		if !ok || cfg["index"] == false {
			return false, fmt.Errorf("expected an indexed field mapping")
		}
		kind, _ = cfg["type"].(string)
		if cfg["analyzer"] != nil {
			analyzer = cfg["analyzer"]
		}
		if subfields, ok := cfg["fields"].(map[string]any); ok {
			if _, exists := subfields["_substring"]; exists {
				return false, fmt.Errorf("substring companion conflicts with a named subfield")
			}
		}
	}
	types := []any{kind}
	if existing := m["x-antfly-types"]; existing != nil {
		var ok bool
		types, ok = existing.([]any)
		if !ok {
			return false, fmt.Errorf("invalid x-antfly-types")
		}
		if len(types) == 0 {
			types = []any{kind}
		}
	}
	if slices.Contains(types, any("text")) && slices.Contains(types, any("html")) {
		return false, fmt.Errorf("text and html together do not emit a lexical field")
	}
	// Native candidate resolution needs the same emitted name in every
	// document type. A substring root cannot also own the lexical slot.
	if analyzer == "substring" {
		return false, fmt.Errorf("substring root analyzer requires explicit migration to a lexical root and companion")
	}
	if slices.Contains(types, any("substring")) {
		return false, nil
	}
	if !slices.Contains(types, any("text")) && !slices.Contains(types, any("html")) && !slices.Contains(types, any("search_as_you_type")) {
		return false, fmt.Errorf("explicit lexical mapping required")
	}
	m["x-antfly-types"] = append(types, "substring")
	return true, nil
}

func (p *Publisher) PreviewSubstringSchema(ctx context.Context, table string, fields []string) (SubstringSchemaPlan, error) {
	if err := ValidateProcessing(&ProcessingDeclaration{SubstringFields: fields}); err != nil {
		return SubstringSchemaPlan{}, err
	}
	raw, err := p.call(ctx, "GET", tablePath(table), nil)
	if err != nil {
		return SubstringSchemaPlan{}, err
	}
	return PreviewTableSubstringSchema(raw, fields)
}

// PreviewTableSubstringSchema plans against one native table response, including its version and rebuild inventory.
func PreviewTableSubstringSchema(raw []byte, fields []string) (SubstringSchemaPlan, error) {
	if err := ValidateProcessing(&ProcessingDeclaration{SubstringFields: fields}); err != nil {
		return SubstringSchemaPlan{}, err
	}
	var tableInfo struct {
		Schema  map[string]any `json:"schema"`
		Indexes map[string]struct {
			Type string `json:"type"`
		} `json:"indexes"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&tableInfo); err != nil {
		return SubstringSchemaPlan{}, err
	}
	// The native schema endpoint treats an omitted generation as version zero.
	// A change planned against an existing table always needs its strong ETag.
	if _, exists := tableInfo.Schema["version"]; !exists && tableInfo.Schema != nil {
		tableInfo.Schema["version"] = json.Number("0")
	}
	plan, err := applySubstringFields(tableInfo.Schema, fields)
	if err != nil {
		return SubstringSchemaPlan{}, err
	}
	if plan.Schema == nil {
		return plan, nil
	}
	for name, index := range tableInfo.Indexes {
		if index.Type == "full_text" {
			plan.FullTextRebuildCandidates = append(plan.FullTextRebuildCandidates, name)
		}
	}
	slices.Sort(plan.FullTextRebuildCandidates)
	return plan, nil
}
