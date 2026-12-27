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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// KnowledgeMention is trusted ingestion input. Readers are authenticated
// credential principals. An empty list denies the mention to everyone.
// The vector must represent this mention alone. Relationships belong to
// the originating mention, and can only reference local mentions.
type KnowledgeMention struct {
	LocalID   string
	Readers   []string
	Embedding []float32
	Targets   []string
}

type projectionSource struct {
	source   Source
	domain   KnowledgeDomain
	revision string
	expires  int64
	field    string
}
type contribution struct {
	ID        string    `json:"id"`
	EntityID  string    `json:"entity_id"`
	Label     string    `json:"label"`
	Embedding []float32 `json:"embedding"`
	Neighbors []string  `json:"neighbors"`
}

// Only the operator and the live reader use these primary references.
type contributionOwner struct {
	key, sourceID, revision, localID string
	explicit                         bool
}

// A missing map opts into issuer-only mention lists. An explicit null
// or empty map denies all, including on the first projection.
type mentionPermissions map[string]Permissions

func (m *mentionPermissions) UnmarshalJSON(raw []byte) error {
	var permissions map[string]Permissions
	if err := json.Unmarshal(raw, &permissions); err != nil {
		return err
	}
	if permissions == nil {
		permissions = map[string]Permissions{}
	}
	*m = permissions
	return nil
}

type contributionRecord struct {
	ID          string                        `json:"source_id"`
	Source      struct{ ID, Revision string } `json:"source"`
	Permissions *Permissions                  `json:"permissions"`
	Mentions    mentionPermissions            `json:"knowledge_permissions"`
}

func (r *contributionRecord) permits(owner contributionOwner, principal string) bool {
	if r.ID != owner.sourceID || r.Source.ID != owner.sourceID || r.Source.Revision != owner.revision ||
		r.Permissions == nil || !permitsContribution(r.Permissions, principal) {
		return false
	}
	if r.Mentions == nil {
		return !owner.explicit
	}
	permission, ok := r.Mentions[owner.localID]
	return ok && permitsContribution(&permission, principal)
}

type knowledgeEvent struct {
	redirect   string
	targets    []string
	owner      contributionOwner
	Tenant     string       `json:"tenant_id"`
	Audience   string       `json:"audience_id"`
	Collection string       `json:"collection"`
	Revision   uint64       `json:"revision"`
	Evidence   contribution `json:"evidence"`
}

// KnowledgeProjection holds one immutable source publication per owner.
// Build it on the issuer, never from a tenant request. Source and reader
// indexes are built once and reused for the entire publication.
type KnowledgeProjection struct {
	client                           Publisher
	catalog                          string
	tenant, audience, collection     string
	input, namespace                 string
	promote, fuzzy                   bool
	maxEdits                         uint8
	authorityID                      uint32
	owners                           map[string]projectionSource
	events                           []knowledgeEvent
	seen                             map[string]int
	curated                          bool
	similarityMilli, nameWeightMilli uint16
	scoreProgram                     string
	readers                          map[string]map[string][]int
}

func (s projectionSource) current(r CatalogRecord) bool {
	b := r.Source
	return b.Status == "searchable" && b.ID == s.domain.SourceID && b.RecordSourceID() == b.ID && b.Table == s.source.Table &&
		b.ValidUntil != nil && *b.ValidUntil > time.Now().Unix() && b.PublishedRevision != "" && r.PublishedRevision == b.PublishedRevision &&
		b.AcquisitionID == s.domain.AcquisitionID && reflect.DeepEqual(s.source.Knowledge, b.Knowledge) &&
		r.Permissions.Mode == "" && r.Permissions.Public == s.source.Permissions.Public && slices.Equal(r.Permissions.Readers, s.source.Permissions.Readers)
}

type projectionScope struct{ group, tenant, audience string }

// KnowledgeProjector is an immutable, indexed deployment. Compile it
// once per reviewed policy revision, including when opening many tenants.
type KnowledgeProjector struct {
	client  Publisher
	catalog string
	scopes  map[projectionScope][]projectionSource
}

func (domains KnowledgeDomains) CompileKnowledgeProjector(client *Publisher, profile Profile) (*KnowledgeProjector, error) {
	if client == nil || client.Endpoint != profile.Endpoint || len(domains) == 0 {
		return nil, errors.New("invalid knowledge projection")
	}
	if err := domains.validate(profile, ""); err != nil {
		return nil, err
	}
	index := &KnowledgeProjector{client: *client, catalog: profile.CatalogTable, scopes: map[projectionScope][]projectionSource{}}
	chosen := make(map[string]KnowledgeDomain, len(domains))
	for _, d := range domains {
		if d.ContributionACL {
			chosen[d.SourceID] = d
		}
	}
	for _, s := range profile.Sources {
		d, ok := chosen[s.ID]
		if !ok {
			continue
		}
		if _, ok := profile.Connections[s.Connection]; !ok {
			continue
		}
		// Snapshot the validated input. Later edits to a mutable profile must
		// never widen an already compiled policy.
		raw, err := json.Marshal(s)
		if err != nil {
			return nil, err
		}
		var owned Source
		if err = decodeJSONExact(raw, &owned); err != nil {
			return nil, err
		}
		enrichments, _ := owned.Processing.Indexes[0].Config["enrichments"].([]any)
		if len(enrichments) != 2 {
			return nil, errors.New("expected direct extraction")
		}
		asset, _ := enrichments[0].(map[string]any)
		field, _ := asset["field"].(string)
		if template, ok := asset["template"].(string); ok && strings.HasPrefix(template, "{{{") && strings.HasSuffix(template, "}}}") {
			field = template[3 : len(template)-3]
		}
		if field == "" || asset["producer"] != nil {
			return nil, errors.New("projection requires a local structured extraction field")
		}
		scope := projectionScope{d.SharedGroup, d.TenantID, d.AudienceID}
		index.scopes[scope] = append(index.scopes[scope], projectionSource{source: owned, domain: d, field: field})
	}
	return index, nil
}

// Open selects only the owners within a single tenant/audience range.
// A stale or disconnected acquisition is inert.
func (index *KnowledgeProjector) Open(ctx context.Context, group, tenant, audience, collection string) (*KnowledgeProjection, error) {
	sources := index.scopes[projectionScope{group, tenant, audience}]
	if len(sources) == 0 || !validBindingName(collection) || len(collection) > 256 {
		return nil, errors.New("invalid knowledge projection scope")
	}
	q := &KnowledgeProjection{client: index.client, catalog: index.catalog, tenant: tenant, audience: audience, collection: collection, owners: map[string]projectionSource{}, readers: map[string]map[string][]int{}, seen: map[string]int{}}
	first := sources[0]
	q.input = first.source.Table
	q.namespace = first.source.Knowledge.Entities[0].Namespace
	q.curated = first.domain.Curated
	q.similarityMilli = first.domain.SimilarityMilli
	q.nameWeightMilli = first.domain.NameWeightMilli
	q.scoreProgram = first.domain.ScoreProgram
	q.fuzzy = first.domain.Fuzzy
	q.maxEdits = first.domain.MaxEdits
	q.authorityID = first.domain.AuthorityID
	resolver := first.source.Processing.Indexes[0].Config["resolvers"].([]any)[0].(map[string]any)
	q.promote = resolver["promote"] == true
	ids := make([]string, len(sources))
	for i, s := range sources {
		if s.source.Table != q.input || s.source.Knowledge.Entities[0].Namespace != q.namespace {
			return nil, errors.New("inconsistent knowledge scope")
		}
		ids[i] = s.source.ID
	}
	records, err := (CatalogStore{Client: &q.client, Table: q.catalog}).Read(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, owner := range sources {
		id := owner.source.ID
		if owner.current(records[id]) {
			owner.revision = records[id].PublishedRevision
			owner.expires = *records[id].Source.ValidUntil
			q.owners[id] = owner
		}
	}
	return q, nil
}

// Mirror the exact key template's slug helper. Compact native manifests
// carry only doc_ref and the local ID. Compare the entire key against the
// owner record so even a same-domain curation redirect fails closed.
func mentionSlug(text string) string {
	text = strings.ReplaceAll(text, "’", "'")
	alnum := func(b byte) bool { return b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' }
	var out strings.Builder
	space := false
	for i := 0; i < len(text); i++ {
		b := text[i]
		if b == '\'' && out.Len() > 0 && !space && i+1 < len(text) && (text[i+1] == 's' || text[i+1] == 'S') && (i+2 == len(text) || !alnum(text[i+2])) {
			i++
			continue
		}
		if !alnum(b) {
			space = out.Len() > 0
			continue
		}
		if space {
			out.WriteByte('_')
			space = false
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		out.WriteByte(b)
	}
	return out.String()
}

type localResolution struct {
	ID       string                      `json:"local_id"`
	Decision string                      `json:"decision"`
	Ref      struct{ Table, Key string } `json:"doc_ref"`
}

// AddRecord binds a revision to the raw record and its own native
// resolution artifact. No canonical document, promoted alias or graph
// traversal is an input. A failed record adds no partial contributions.
func (q *KnowledgeProjection) AddRecord(ctx context.Context, sourceID, relativeKey, sourceRevision string, revision uint64, mentions []KnowledgeMention) ([]string, error) {
	owner, ok := q.owners[sourceID]
	if !ok || sourceRevision == "" || revision == 0 || len(mentions) == 0 || len(mentions) > 65536-len(q.events) {
		return nil, errors.New("invalid contribution source or revision")
	}
	s := owner.source
	e := s.Knowledge.Entities[0]
	key, err := IdentityKey(sourceID, s.Identity.Namespace, relativeKey, "")
	if err != nil {
		return nil, err
	}
	path := tablePath(s.Table) + "/documents/" + url.PathEscape(key)
	var record contributionRecord
	raw, err := q.client.call(ctx, "GET", path, nil)
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &record) != nil || record.ID != sourceID || record.Source.ID != sourceID || record.Source.Revision != sourceRevision || record.Permissions == nil || record.Permissions.Mode != "" || json.Unmarshal(raw, &fields) != nil {
		return nil, errors.New("owner record changed")
	}
	var facts struct {
		Entities  []struct{ ID, Label, Text string }
		Relations []struct{ Source, Target string }
	}
	pathFields := strings.Split(owner.field, ".")
	for _, field := range pathFields[:len(pathFields)-1] {
		rawField := fields[field]
		fields = nil
		if field == "" || json.Unmarshal(rawField, &fields) != nil {
			return nil, errors.New("invalid local extraction path")
		}
	}
	if json.Unmarshal(fields[pathFields[len(pathFields)-1]], &facts) != nil {
		return nil, errors.New("missing local extraction")
	}
	body, err := q.client.call(ctx, "GET", path+"/artifacts/"+url.PathEscape(e.ResolutionArtifact), nil)
	if err != nil {
		return nil, err
	}
	var manifest struct {
		Document   string `json:"document_id"`
		Artifact   string `json:"artifact_name"`
		Resolution struct{ Entities []localResolution }
	}
	if json.Unmarshal(body, &manifest) != nil || manifest.Document != key || manifest.Artifact != e.ResolutionArtifact {
		return nil, errors.New("unexpected resolution owner")
	}
	resolved := map[string]localResolution{}
	for _, r := range manifest.Resolution.Entities {
		if r.ID == "" || resolved[r.ID].ID != "" {
			return nil, errors.New("ambiguous resolution")
		}
		resolved[r.ID] = r
	}
	primary := map[string][2]string{}
	for _, f := range facts.Entities {
		if _, exists := primary[f.ID]; exists {
			return nil, errors.New("ambiguous local mention")
		}
		primary[f.ID] = [2]string{f.Label, f.Text}
	}
	type edge struct{ from, to string }
	edges := map[edge]bool{}
	for _, r := range facts.Relations {
		edges[edge{r.Source, r.Target}] = true
	}
	selected := map[string]bool{}
	for _, m := range mentions {
		r := resolved[m.LocalID]
		fact := primary[m.LocalID]
		kind, name := mentionSlug(fact[0]), mentionSlug(fact[1])
		if selected[m.LocalID] || m.LocalID == "" || len(m.Targets) > 128 || len(m.Embedding) == 0 || len(m.Embedding) > 1024 ||
			(r.Decision != "new" && r.Decision != "match") || kind == "" || name == "" || r.Ref.Table != e.Table ||
			r.Ref.Key != e.Namespace+kind+"/"+name {
			return nil, errors.New("missing or redirected local resolution")
		}
		selected[m.LocalID] = true
	}
	events := make([]knowledgeEvent, len(mentions))
	ids := make([]string, len(mentions))
	idFor := func(local string) string {
		identity, _ := json.Marshal([]string{"knowledge-contribution-v1", key, e.Name, local})
		return fmt.Sprintf("%x", sha256.Sum256(identity))
	}
	for i, m := range mentions {
		r := resolved[m.LocalID]
		id := idFor(m.LocalID)
		if _, exists := q.seen[id]; exists {
			return nil, errors.New("duplicate contribution")
		}
		ids[i] = id
		item := contribution{id, r.Ref.Key, primary[m.LocalID][1], slices.Clone(m.Embedding), nil}
		var targets []string
		for _, target := range m.Targets {
			if !selected[target] || !edges[edge{m.LocalID, target}] {
				return nil, errors.New("non-local relationship")
			}
			item.Neighbors = append(item.Neighbors, resolved[target].Ref.Key)
			targets = append(targets, idFor(target))
		}
		events[i] = knowledgeEvent{targets: targets, owner: contributionOwner{key, sourceID, sourceRevision, m.LocalID, record.Mentions != nil}, Tenant: q.tenant, Audience: q.audience, Collection: q.collection, Revision: revision, Evidence: item}
	}
	again, err := q.client.call(ctx, "GET", path, nil)
	if err != nil || !slices.Equal(again, raw) {
		return nil, errors.New("owner changed during projection")
	}
	for i, m := range mentions {
		q.seen[ids[i]] = len(q.events) + i
		for _, principal := range m.Readers {
			if principal == "" || !permitsContribution(s.Permissions, principal) || !record.permits(events[i].owner, principal) {
				continue
			}
			if q.readers[principal] == nil {
				q.readers[principal] = map[string][]int{}
			}
			q.readers[principal][sourceID] = append(q.readers[principal][sourceID], len(q.events)+i)
		}
	}
	q.events = append(q.events, events...)
	return ids, nil
}

func permitsContribution(p *Permissions, principal string) bool {
	return p.Mode == "" && (p.Public || slices.Contains(p.Readers, principal))
}

// Redirect binds a curated decision to two specific pieces of evidence
// in this projection. A reader missing either one sees no redirect.
// The SDK validates the complete mapping at publication time.
func (q *KnowledgeProjection) Redirect(from, to string) error {
	i, fromOK := q.seen[from]
	j, toOK := q.seen[to]
	if !q.curated || !fromOK || !toOK || from == to {
		return errors.New("unbound knowledge redirect")
	}
	src, dst := q.events[i].Evidence.EntityID, q.events[j].Evidence.EntityID
	if src == dst || src[:strings.LastIndex(src, "/")+1] != dst[:strings.LastIndex(dst, "/")+1] || q.events[i].redirect != "" {
		return errors.New("invalid or duplicate knowledge redirect")
	}
	q.events[i].redirect = to
	return nil
}

// TenantEvents is the wire boundary with the independently versioned SDK.
func (q *KnowledgeProjection) TenantEvents(tenant, audience, collection string) ([]byte, error) {
	if q.tenant != tenant || q.audience != audience || q.collection != collection {
		return nil, errors.New("projection scope changed")
	}
	return json.Marshal(q.events)
}

// TenantAuthority binds every evidence ordinal to the exact source
// snapshot. Only the issuer and the native authorization layer see these
// keys. Tenant search never accepts table names or owners from callers.
func (q *KnowledgeProjection) TenantAuthority(ctx context.Context, tenant, audience, collection string) ([]byte, error) {
	if tenant != q.tenant || audience != q.audience || collection != q.collection {
		return nil, errors.New("projection scope changed")
	}
	tableID := func(name string) (uint64, error) {
		raw, err := q.client.call(ctx, "GET", tablePath(name), nil)
		if err != nil {
			return 0, err
		}
		var status struct {
			ID string `json:"table_id"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return 0, errors.New("invalid source table status")
		}
		id, err := strconv.ParseUint(status.ID, 10, 64)
		if err != nil || id == 0 {
			return 0, errors.New("unbound source table")
		}
		return id, nil
	}
	catalog := (CatalogStore{Table: q.catalog}).table()
	inputID, err := tableID(q.input)
	if err != nil {
		return nil, err
	}
	catalogID, err := tableID(catalog)
	if err != nil {
		return nil, err
	}
	owners := make(map[string]any, len(q.events))
	for _, ev := range q.events {
		o := ev.owner
		binding := q.owners[o.sourceID]
		witness := map[string]any{"source_id": o.sourceID, "record_key": o.key, "local_id": o.localID, "revision": o.revision, "explicit": o.explicit, "publication": binding.revision, "expires": binding.expires, "acquisition_id": binding.domain.AcquisitionID}
		if ev.redirect != "" {
			witness["redirect"] = ev.redirect
		}
		if len(ev.targets) > 0 {
			witness["targets"] = ev.targets
		}
		owners[ev.Evidence.ID] = witness
	}
	policy := map[string]any{"source_table": q.input, "source_table_id": inputID, "catalog_table": catalog, "catalog_table_id": catalogID, "namespace": q.namespace, "promote": q.promote, "fuzzy": q.fuzzy}
	if q.curated {
		policy["curated"] = true
	}
	if q.similarityMilli != 0 {
		policy["similarity_milli"] = q.similarityMilli
		policy["name_weight_milli"] = q.nameWeightMilli
		if q.scoreProgram != "" {
			policy["score_program"] = q.scoreProgram
		}
	}
	if q.maxEdits != 0 {
		policy["max_edits"] = q.maxEdits
	}
	if q.authorityID != 0 {
		policy["authority_id"] = q.authorityID
	}
	return json.Marshal(map[string]any{"policy": policy, "owners": owners})
}

// TenantAllow checks the currently published source fences for this
// principal only. A revoked or replaced acquisition loses all of its
// support. A new acquisition requires a new projection and review.
func (q *KnowledgeProjection) TenantAllow(ctx context.Context, tenant, audience, collection, principal string) (map[string]uint64, int64, error) {
	if q.tenant != tenant || q.audience != audience || q.collection != collection || principal == "" {
		return nil, 0, errors.New("projection scope changed")
	}
	ids := make([]string, 0, len(q.readers[principal]))
	for id := range q.readers[principal] {
		ids = append(ids, id)
	}
	records, err := (CatalogStore{Client: &q.client, Table: q.catalog}).Read(ctx, ids)
	if err != nil {
		return nil, 0, err
	}
	allow := map[string]uint64{}
	byKey := make(map[string][]int)
	var table string
	var expires int64
	for id, indices := range q.readers[principal] {
		owner := q.owners[id]
		live := records[id]
		if !owner.current(live) || live.PublishedRevision != owner.revision {
			continue
		}
		if expires == 0 || expires > *live.Source.ValidUntil {
			expires = *live.Source.ValidUntil
		}
		table = owner.source.Table
		for _, i := range indices {
			key := q.events[i].owner.key
			byKey[key] = append(byKey[key], i)
		}
	}
	// Fetch only the primary ACLs supporting this principal, once per
	// record even when it contains many mentions. Missing rows withdraw
	// all their evidence. Never use a cached discovery response here.
	keys := make([]string, 0, len(byKey))
	for key := range byKey {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for len(keys) > 0 {
		n := min(100, len(keys))
		if err := q.authorizeRecords(ctx, principal, table, keys[:n], byKey, allow); err != nil {
			return nil, 0, err
		}
		keys = keys[n:]
	}
	return allow, expires, nil
}

func (q *KnowledgeProjection) authorizeRecords(ctx context.Context, principal, table string, keys []string, byKey map[string][]int, allow map[string]uint64) error {
	request := map[string]any{"query": documentIDsQuery(keys), "limit": len(keys), "fields": []string{"source_id", "source", "permissions", "knowledge_permissions"}, "order_by": []any{map[string]any{"field": "_id", "desc": false}}}
	data, err := q.client.callRead(ctx, "POST", tablePath(table)+"/query", request)
	if err != nil {
		return err
	}
	var result struct {
		Responses []struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error"`
			queryFreshness
			Hits struct {
				Hits []struct {
					ID     string             `json:"_id"`
					Record contributionRecord `json:"_source"`
				} `json:"hits"`
			} `json:"hits"`
		} `json:"responses"`
	}
	if decodeSyncJSON(data, &result) != nil || len(result.Responses) != 1 {
		return errors.New("invalid contribution authorization snapshot")
	}
	response := result.Responses[0]
	if !response.readable() || response.Status != 200 || len(response.Error) > 0 && string(response.Error) != "null" {
		return errors.New("incomplete contribution authorization snapshot")
	}
	for _, hit := range response.Hits.Hits {
		if _, ok := slices.BinarySearch(keys, hit.ID); !ok || len(byKey[hit.ID]) == 0 {
			return errors.New("unexpected contribution owner")
		}
		for _, i := range byKey[hit.ID] {
			ev := q.events[i]
			if hit.Record.permits(ev.owner, principal) {
				allow[ev.Evidence.ID] = ev.Revision
			}
		}
		delete(byKey, hit.ID)
	}
	return nil
}
