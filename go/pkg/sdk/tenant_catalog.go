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

package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	jsonv2 "github.com/go-json-experiment/json"
)

// TenantPlacementPlan is private operator intent for one tenant. The
// worker needs a separate credential, grant and serving policy on both
// sides. The operator never writes a handoff or checkpoint directly.
type TenantPlacementPlan struct {
	TenantID      string                  `json:"tenant_id"`
	GrantsTableID uint64                  `json:"grants_table_id"`
	Generation    uint64                  `json:"generation"`
	Mode          string                  `json:"mode"`
	Worker        string                  `json:"worker"`
	Targets       []TenantPlacementTarget `json:"targets"`
	Text          bool                    `json:"text,omitempty"`
	Vector        bool                    `json:"vector,omitempty"`
	Promote       TenantWorkThresholds    `json:"promote,omitempty"`
	Demote        TenantWorkThresholds    `json:"demote,omitempty"`
	ColdWindows   uint8                   `json:"cold_windows,omitempty"`
}

type TenantPlacementTarget struct {
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Root        uint64 `json:"root"`
	Target      uint64 `json:"target"`
}

// Thresholds are amounts per configured observation window. Zero on
// promotion disables a dimension. ServiceUS measures elapsed time.
type TenantWorkThresholds struct {
	Reads         uint64 `json:"reads,omitempty"`
	ReadBytes     uint64 `json:"read_bytes,omitempty"`
	WriteBytes    uint64 `json:"write_bytes,omitempty"`
	TextQueries   uint64 `json:"text_queries,omitempty"`
	VectorQueries uint64 `json:"vector_queries,omitempty"`
	Candidates    uint64 `json:"candidates,omitempty"`
	IndexBytes    uint64 `json:"index_bytes,omitempty"`
	ServiceUS     uint64 `json:"service_us,omitempty"`
}

func (w TenantWorkThresholds) values() [8]uint64 {
	return [8]uint64{w.Reads, w.ReadBytes, w.WriteBytes, w.TextQueries, w.VectorQueries, w.Candidates, w.IndexBytes, w.ServiceUS}
}

type placementMember struct {
	Root   uint64 `json:"root"`
	Target uint64 `json:"target"`
	Source string `json:"source"`
}
type placementRequest struct {
	Root        uint64               `json:"root"`
	Target      uint64               `json:"target"`
	Generation  uint64               `json:"generation"`
	Mode        string               `json:"mode"`
	Worker      string               `json:"worker"`
	Text        bool                 `json:"text,omitempty"`
	Vector      bool                 `json:"vector,omitempty"`
	Promote     TenantWorkThresholds `json:"promote"`
	Demote      TenantWorkThresholds `json:"demote"`
	ColdWindows uint8                `json:"cold_windows,omitempty"`
	Members     []placementMember    `json:"members,omitempty"`
}

func (p TenantPlacementPlan) requests() (map[string]placementRequest, error) {
	scope, err := NewTenantPartition(p.TenantID)
	if err != nil {
		return nil, err
	}
	scheme, name, _ := strings.Cut(p.Worker, ":")
	if (scheme != "basic" && scheme != "api-key") || name == "" || !utf8.ValidString(name) || strings.ContainsRune(name, 0) || len(p.Worker) > 256 ||
		p.GrantsTableID == 0 || p.Generation == 0 || p.ColdWindows == 1 || len(p.Targets) == 0 || len(p.Targets) > 8 ||
		(p.Mode == "indexes") != (p.Text || p.Vector) {
		return nil, errors.New("invalid tenant placement scope")
	}
	switch p.Mode {
	case "shared", "dedicated":
	case "observe", "automatic", "indexes", "retire":
		if len(p.Targets) != 1 {
			return nil, errors.New("grouped placement requires an explicit owner")
		}
	default:
		return nil, errors.New("unknown tenant placement mode")
	}
	cold := p.Demote.values()
	for i, hot := range p.Promote.values() {
		if (hot != 0 || cold[i] != 0) && cold[i] >= hot {
			return nil, errors.New("invalid placement thresholds")
		}
	}
	ids := map[uint64]bool{0: true, p.GrantsTableID: true}
	names := map[string]bool{migrationControl: true}
	var members []placementMember
	for _, t := range p.Targets {
		if t.Source == t.Destination || t.Root == t.Target || !tenantIdentifier.MatchString(t.Source) || !tenantIdentifier.MatchString(t.Destination) ||
			ids[t.Root] || ids[t.Target] || names[t.Source] || names[t.Destination] {
			return nil, errors.New("invalid or overlapping tenant placement tables")
		}
		ids[t.Root], ids[t.Target], names[t.Source], names[t.Destination] = true, true, true, true
		if len(p.Targets) > 1 {
			members = append(members, placementMember{t.Root, t.Target, t.Source})
		}
	}
	slices.SortFunc(members, func(a, b placementMember) int {
		if a.Root < b.Root {
			return -1
		}
		if a.Root > b.Root {
			return 1
		}
		return 0
	})
	requests := make(map[string]placementRequest, len(p.Targets))
	for _, t := range p.Targets {
		key := fmt.Sprintf("c1/%d/%splacement", t.Root, scope.prefix)
		r := placementRequest{Root: t.Root, Target: t.Target, Generation: p.Generation, Mode: p.Mode, Worker: p.Worker,
			Text: p.Text, Vector: p.Vector, Promote: p.Promote, Demote: p.Demote, ColdWindows: p.ColdWindows, Members: members}
		if raw, err := json.Marshal(r); err != nil || len(raw) > 4096 {
			return nil, errors.New("oversized placement request")
		}
		requests[key] = r
	}
	return requests, nil
}

// Validate checks the complete group without issuing network requests.
func (p TenantPlacementPlan) Validate() error { _, err := p.requests(); return err }

var ErrPlacementConflict = errors.New("tenant placement generation or identity conflict")

func (r placementRequest) changed(raw []byte) (bool, error) {
	if raw == nil {
		return true, nil
	}
	var prior placementRequest
	if len(raw) > 4096 || jsonv2.Unmarshal(raw, &prior, jsonv2.RejectUnknownMembers(true)) != nil ||
		prior.Root != r.Root || prior.Target != r.Target || prior.Generation == 0 || prior.Generation > r.Generation {
		return false, ErrPlacementConflict
	}
	if prior.Generation < r.Generation {
		return true, nil
	}
	a, _ := json.Marshal(prior)
	b, _ := json.Marshal(r)
	if !bytes.Equal(a, b) {
		return false, ErrPlacementConflict
	}
	return false, nil
}

// ApplyTenantPlacement writes all intents in one version-checked
// transaction. Reissue the identical plan after an uncertain commit.
// Completion means the request is stored. Wait for worker progress
// separately before advertising a change in ownership.
func (c *AntflyClient) ApplyTenantPlacement(ctx context.Context, p TenantPlacementPlan) error {
	requests, err := p.requests()
	if err != nil {
		return err
	}
	tables := map[string]uint64{migrationControl: p.GrantsTableID}
	for _, t := range p.Targets {
		tables[t.Source], tables[t.Destination] = t.Root, t.Target
	}
	for name, id := range tables {
		table, err := c.GetTable(ctx, name)
		if err != nil {
			return err
		}
		if table == nil || table.TableId != strconv.FormatUint(id, 10) {
			return ErrPlacementConflict
		}
	}
	tx := c.NewTransaction()
	reader := TenantMigration{client: c}
	docs := map[string]any{}
	for key, req := range requests {
		raw, err := reader.read(ctx, tx, migrationControl, key)
		if err != nil {
			return err
		}
		change, err := req.changed(raw)
		if err != nil {
			return err
		}
		if !change {
			continue
		}
		data, err := json.Marshal(req)
		if err != nil {
			return err
		}
		var doc map[string]any
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			return err
		}
		docs[key] = doc
	}
	if len(docs) == 0 {
		return nil
	}
	result, err := tx.Commit(ctx, map[string]BatchRequest{migrationControl: {Inserts: docs, SyncLevel: SyncLevelWrite}})
	if err != nil {
		return err
	}
	if result != nil && result.Conflict != nil {
		return ErrPlacementConflict
	}
	if result == nil || result.Status != "committed" {
		return errors.New("placement publication unconfirmed")
	}
	return nil
}
