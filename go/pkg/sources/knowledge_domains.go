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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sources/internal/declarations"
	"github.com/antflydb/antfly/go/pkg/sources/management"
)

const (
	MaxProfileSources        = 10000
	MaxProfileBytes          = 64 << 20
	MaxCatalogBytes          = 64 << 20
	MaxKnowledgeDomainsBytes = 8 << 20
)

// KnowledgeDomain is operator policy, never a source or request attribute.
// A shared group uses one physical pair and recipe with distinct key ranges.
// ContributionACL isolates restricted recipes from uniform audiences.
// Fuzzy defaults to one edit. MaxEdits can raise the bound to four.
// AuthorityID requires a matching node-local live ACL provider.
// Curated enables explicit evidence redirects. SimilarityMilli enables
// reader-local semantic resolution. NameWeightMilli blends in name similarity.
// ScoreProgram replaces this blend with a bounded v7 postfix expression.
type KnowledgeDomain struct {
	Curated         bool   `json:"curated,omitempty"`
	SimilarityMilli uint16 `json:"similarity_milli,omitempty"`
	NameWeightMilli uint16 `json:"name_weight_milli,omitempty"`
	ScoreProgram    string `json:"score_program,omitempty"`
	ContributionACL bool   `json:"contribution_acl,omitempty"`
	MaxEdits        uint8  `json:"max_edits,omitempty"`
	AuthorityID     uint32 `json:"authority_id,omitempty"`
	Fuzzy           bool   `json:"fuzzy,omitempty"`
	SharedGroup     string `json:"shared_group,omitempty"`
	SourceID        string `json:"source_id"`
	TenantID        string `json:"tenant_id"`
	AudienceID      string `json:"audience_id"`
	AcquisitionID   string `json:"acquisition_id"`
	BindingDigest   string `json:"binding_digest"`
}

// validScoreProgram checks the v7 postfix wire format before publication.
// Keep its limits in sync with tenant_resolution.ScoreProgram in the reader.
func validScoreProgram(program string, threshold, weight uint16) bool {
	if program == "" {
		return true
	}
	if len(program) > 256 || threshold == 0 || weight != 0 {
		return false
	}
	words := strings.Split(program, " ")
	if len(words) > 64 {
		return false
	}
	depth := 0
	for _, word := range words {
		arity := 0
		switch word {
		case "cosine", "prefix", "length", "support":
		case "add", "sub", "mul", "min", "max", "ge":
			arity = 2
		case "choose":
			arity = 3
		default:
			if word == "" || len(word) > 4 || len(word) > 1 && word[0] == '0' || len(word) == 4 && word != "1000" || strings.Trim(word, "0123456789") != "" {
				return false
			}
		}
		if depth < arity {
			return false
		}
		depth += 1 - arity
		if depth > 16 {
			return false
		}
	}
	return depth == 1
}

func (d KnowledgeDomain) identity() (string, error) {
	if !validScoreProgram(d.ScoreProgram, d.SimilarityMilli, d.NameWeightMilli) || d.SimilarityMilli > 1000 || d.NameWeightMilli > 1000 || (d.NameWeightMilli != 0 && d.SimilarityMilli == 0) {
		return "", errors.New("invalid semantic matching policy")
	}
	if (d.Fuzzy || d.AuthorityID != 0 || d.Curated || d.SimilarityMilli != 0) && !d.ContributionACL || d.MaxEdits > 4 || (d.MaxEdits != 0 && !d.Fuzzy) {
		return "", errors.New("invalid knowledge contribution authority or edit distance")
	}
	if d.ContributionACL && d.SharedGroup == "" || !canonicalID(d.SourceID) || !validBindingName(d.TenantID) || !validBindingName(d.AudienceID) || len(d.TenantID) > 256 || len(d.AudienceID) > 256 {
		return "", errors.New("invalid knowledge domain")
	}
	if d.SharedGroup != "" {
		if !validBindingName(d.SharedGroup) || len(d.SharedGroup) > 256 {
			return "", errors.New("invalid shared knowledge group")
		}
		name, tag := d.SharedGroup, "antfly-shared-domain-v1"
		if d.ContributionACL {
			name = "contribution-acl\x00" + name
			tag = "antfly-contribution-domain-v1"
			if d.Fuzzy {
				name = "fuzzy\x00" + name
				tag = "antfly-contribution-fuzzy-domain-v1"
			}
			// A change of authority or matching radius must not reuse old
			// primary or entity namespaces, even with an unchanged group.
			if d.Curated || d.SimilarityMilli != 0 {
				scope := fmt.Sprintf("v3/%d/%d/%t/%d/%d/", d.MaxEdits, d.AuthorityID, d.Curated, d.SimilarityMilli, d.NameWeightMilli)
				if d.ScoreProgram != "" {
					scope = fmt.Sprintf("v4/%x/%s", sha256.Sum256([]byte(d.ScoreProgram)), scope)
				}
				name, tag = scope+name, scope+tag
			} else if d.MaxEdits != 0 || d.AuthorityID != 0 {
				scope := fmt.Sprintf("v2/%d/%d/", d.MaxEdits, d.AuthorityID)
				name, tag = scope+name, scope+tag
			}
		}
		group := sha256.Sum256([]byte(name))
		witness, _ := json.Marshal([]string{tag, d.SharedGroup, d.TenantID, d.AudienceID})
		return fmt.Sprintf("shared-%x-%x", group[:16], sha256.Sum256(witness)), nil
	}
	witness, _ := json.Marshal([]string{"antfly-source-domain-v1", d.TenantID, d.AudienceID, d.SourceID})
	return fmt.Sprintf("private-%x", sha256.Sum256(witness)), nil
}

// RecordNamespace is assigned by the issuer as source.Identity.Namespace
// before first sync. A new tenant or audience necessarily changes every key.
func (d KnowledgeDomain) RecordNamespace() (string, error) {
	id, err := d.identity()
	if err != nil || d.SharedGroup == "" {
		return "", errors.New("shared domain required")
	}
	return "knowledge/v1/" + declarations.SharedDigest(id), nil
}

// Tables returns the reserved input and canonical entity table names.
func (d KnowledgeDomain) Tables() (string, string, error) {
	id, err := d.identity()
	if err != nil {
		return "", "", err
	}
	return declarations.InputTable(id), declarations.EntityTable(id), nil
}

// BuildKnowledgeProcessing derives all storage, resolver, extraction and
// discovery identities from trusted ownership before constructing the recipe.
func (d KnowledgeDomain) BuildKnowledgeProcessing(p KnowledgePreset) (ProcessingDeclaration, KnowledgeDeclaration, ArtifactBinding, error) {
	id, err := d.identity()
	if err != nil || p.SourceID != "" && p.SourceID != d.SourceID || p.EntityTable != "" && p.EntityTable != declarations.EntityTable(id) || p.Audience != "" && p.Audience != d.AudienceID || p.UpstreamArtifact != "" {
		return ProcessingDeclaration{}, KnowledgeDeclaration{}, ArtifactBinding{}, errors.New("pinned resolver requires its own source and extraction")
	}
	if d.ContributionACL {
		_, explicit := p.Resolver["promote"].(bool)
		if len(p.Producer) != 0 || len(p.Resolver) > 0 && (!explicit || len(p.Resolver) != 1) {
			return ProcessingDeclaration{}, KnowledgeDeclaration{}, ArtifactBinding{}, errors.New("contribution ACL requires record-local extraction and matching")
		}
	}
	p.ScopeByAudience = d.SharedGroup == ""
	p.SourceID = d.SourceID
	p.Audience = id
	p.EntityTable = declarations.EntityTable(id)
	if d.SharedGroup != "" {
		return buildKnowledgeProcessing(p, true)
	}
	plan, k, a, err := BuildKnowledgeProcessing(p)
	if err != nil {
		return plan, k, a, err
	}
	k.Mode = management.PrivateSourceTables
	return plan, k, a, ValidateKnowledgeProcessing(&k, &plan, id)
}

// Pin is an offline issuer operation. A changed acquisition, recipe,
// permission set or destination needs a new operator decision.
func (d KnowledgeDomain) Pin(profile Profile) (KnowledgeDomain, error) {
	for _, source := range profile.Sources {
		if source.ID == d.SourceID {
			return d.pin(profile, source, false)
		}
	}
	return d, errors.New("missing knowledge source")
}

// A revoked connection removes the live acquisition witness. Check the
// entire source declaration against the offline policy even while inert.
// Reconnecting must reproduce the approved acquisition identity.
func (d KnowledgeDomain) pin(profile Profile, source Source, allowRevoked bool) (KnowledgeDomain, error) {
	id, err := d.identity()
	if err != nil {
		return d, err
	}
	k := source.Knowledge
	conn, ok := profile.Connections[source.Connection]
	if (!ok && !allowRevoked) || source.Table != declarations.InputTable(id) || source.Permissions == nil || source.Processing == nil || k == nil || k.Audience != id || len(k.Entities) != 1 || len(k.Graphs) != 1 || len(source.Processing.Indexes) != 1 {
		return d, errors.New("pinned source declaration and owner do not match")
	}
	e := k.Entities[0]
	if d.SharedGroup != "" {
		namespace, err := d.RecordNamespace()
		if err != nil || source.Identity.Namespace != namespace || k.Mode != management.SharedDomainTables {
			return d, errors.New("shared acquisition requires its approved record namespace")
		}
	} else if k.Mode != management.PrivateSourceTables || strings.HasPrefix(source.Identity.Namespace, "knowledge/v1/") || e.Namespace != declarations.AudiencePrefix(id)+"source/"+d.SourceID+"/"+e.Name+"/" {
		return d, errors.New("private acquisition requires its own namespace")
	}
	if d.ContributionACL {
		// Recheck handwritten plans. Native promotion is private to the
		// operator. Each reader elects names from its own authorized set.
		resolvers, _ := source.Processing.Indexes[0].Config["resolvers"].([]any)
		if len(resolvers) != 1 || source.Permissions.Mode != "" {
			return d, errors.New("invalid contribution recipe")
		}
		r, _ := resolvers[0].(map[string]any)
		for key := range r {
			switch key {
			case "name", "source_artifact", "resolution_artifact", "source_artifact_kind", "table", "key_template", "candidate_key_prefix", "config_generation", "min_confidence", "promote":
			default:
				return d, errors.New("unsupported contribution resolver option")
			}
		}
		if _, ok := r["promote"].(bool); !ok || fmt.Sprint(r["min_confidence"]) != "0" || fmt.Sprint(r["config_generation"]) != "1" || r["source_artifact_kind"] != "asset" || r["key_template"] != declarations.RecipePrefix(e)+"{{ slug _entity.label }}/{{ slug _entity.text }}" {
			return d, errors.New("contribution resolver must use independent exact keys")
		}
	}
	if e.Table != declarations.EntityTable(id) || e.Index != source.Processing.Indexes[0].Name || len(k.Graphs[0].Entities) != 1 {
		return d, errors.New("graph outside approved domain")
	}
	if err := ValidateKnowledgeProcessing(k, source.Processing, id); err != nil {
		return d, err
	}
	if ok {
		d.AcquisitionID, err = sourceAcquisitionIdentity(source, conn)
		if err != nil {
			return d, err
		}
	}
	declaration, err := sourceAcquisitionIdentity(source, Connection{})
	if err != nil {
		return d, err
	}
	data, err := json.Marshal([]any{id, profile.Endpoint, profile.CatalogTable, profile.DataPlaneTokenEnv, profile.Principals, source.Table, d.AcquisitionID, declaration, source.Permissions, source.PermissionTTLSeconds, k, source.Processing, source.Artifacts, source.Streams, source.SearchVersion})
	if err != nil {
		return d, err
	}
	// Preserve integer precision and order map keys identically across
	// typed preset construction and subsequent JSON profile reloads.
	var canonical any
	if err = decodeJSONExact(data, &canonical); err != nil {
		return d, err
	}
	data, err = json.Marshal(canonical)
	if err != nil {
		return d, err
	}
	d.BindingDigest = fmt.Sprintf("%x", sha256.Sum256(data))
	return d, nil
}

type KnowledgeDomains []KnowledgeDomain

// PinAll resolves each source once for bulk offline provisioning.
func (domains KnowledgeDomains) PinAll(profile Profile) (KnowledgeDomains, error) {
	if len(domains) == 0 || len(domains) > MaxProfileSources || len(profile.Sources) != len(domains) {
		return nil, errors.New("incomplete knowledge domain policy")
	}
	sources := make(map[string]Source, len(profile.Sources))
	for _, s := range profile.Sources {
		sources[s.ID] = s
	}
	pinned := make(KnowledgeDomains, len(domains))
	for i, d := range domains {
		s, ok := sources[d.SourceID]
		if !ok {
			return nil, errors.New("missing knowledge source")
		}
		var err error
		pinned[i], err = d.pin(profile, s, false)
		if err != nil {
			return nil, err
		}
	}
	if err := pinned.validate(profile, ""); err != nil {
		return nil, err
	}
	return pinned, nil
}

func (domains KnowledgeDomains) audienceLookup(legacy string) func(string) string {
	if len(domains) == 0 {
		return func(string) string { return legacy }
	}
	byID := make(map[string]string, len(domains))
	for _, d := range domains {
		byID[d.SourceID], _ = d.identity()
	}
	return func(id string) string { return byID[id] }
}

func (domains KnowledgeDomains) audience(id, legacy string) string {
	if len(domains) == 0 {
		return legacy
	}
	for _, d := range domains {
		if d.SourceID == id {
			s, _ := d.identity()
			return s
		}
	}
	return ""
}

func (domains KnowledgeDomains) validate(profile Profile, legacy string) error {
	if len(domains) > MaxProfileSources || len(domains) > 0 && legacy != "" {
		return errors.New("ambiguous knowledge deployment policy")
	}
	reserved := map[string]string{}
	recipes := map[string]*ProcessingDeclaration{}
	audiences := map[string]Source{}
	approved := map[string]KnowledgeDomain{}
	for _, d := range domains {
		if _, exists := approved[d.SourceID]; exists || len(d.BindingDigest) != 64 || len(d.AcquisitionID) != 64 {
			return errors.New("missing or duplicate knowledge domain pin")
		}
		approved[d.SourceID] = d
		input, entity, err := d.Tables()
		if err != nil {
			return err
		}
		for _, name := range []string{input, entity} {
			if group, exists := reserved[name]; (exists && (d.SharedGroup == "" || group != d.SharedGroup)) || strings.EqualFold(name, profile.CatalogTable) {
				return errors.New("shared knowledge destination")
			}
			reserved[name] = d.SharedGroup
		}
	}
	seen := map[string]bool{}
	for _, source := range profile.Sources {
		if seen[source.ID] {
			return errors.New("duplicate source identity")
		}
		seen[source.ID] = true
		if domain, ok := approved[source.ID]; ok {
			pinned, err := domain.pin(profile, source, true)
			if err != nil || pinned != domain {
				return errors.New("source no longer matches operator knowledge policy")
			}
			if domain.SharedGroup != "" {
				if existing := recipes[source.Table]; existing != nil && !reflect.DeepEqual(existing, source.Processing) {
					return errors.New("sources sharing an input table must use the same native recipe")
				}
				recipes[source.Table] = source.Processing
				if domain.ContributionACL {
					continue
				}
				// Sharing an entity also shares the effects of matching and
				// promotion. Different authorization needs a narrower domain.
				id := source.Knowledge.Audience
				if prior, exists := audiences[id]; exists && (!reflect.DeepEqual(prior.Permissions, source.Permissions) || prior.PermissionTTLSeconds != source.PermissionTTLSeconds) {
					return errors.New("shared knowledge audience has incompatible permissions")
				}
				audiences[id] = source
			}
			continue
		}
		table := strings.ToLower(source.Table)
		if len(domains) > 0 || strings.HasPrefix(source.Identity.Namespace, "knowledge/v1/") || strings.HasPrefix(table, "knowledge_src_") || strings.HasPrefix(table, "knowledge_ent_") || source.Knowledge != nil && (source.Knowledge.Mode == management.PrivateSourceTables || source.Knowledge.Mode == management.SharedDomainTables) {
			return errors.New("isolated knowledge table requires an operator binding")
		}
	}
	return nil
}

// ProcessingAudience validates the complete deployment before an operator
// uses the same credentials for table provisioning and native backfill.
func (domains KnowledgeDomains) ProcessingAudience(profile Profile, id, legacy string) (string, error) {
	if err := domains.validate(profile, legacy); err != nil {
		return "", err
	}
	if len(domains) > 0 {
		for _, source := range profile.Sources {
			if source.ID == id {
				if _, ok := profile.Connections[source.Connection]; !ok {
					return "", errors.New("pinned source connection revoked")
				}
				return domains.audience(id, legacy), nil
			}
		}
		return "", errors.New("missing pinned knowledge source")
	}
	return legacy, nil
}

// CatalogAudience binds private administrative traversal to a reviewed
// acquisition and endpoint. Catalog files alone cannot choose either.
func (domains KnowledgeDomains) CatalogAudience(profile Profile, endpoint string, b Binding) (string, error) {
	if len(domains) == 0 || endpoint != profile.Endpoint {
		return "", errors.New("pinned knowledge endpoint not approved")
	}
	if err := domains.validate(profile, ""); err != nil {
		return "", err
	}
	for _, source := range profile.Sources {
		if source.ID != b.ID || source.Table != b.Table || source.Knowledge == nil || !reflect.DeepEqual(source.Knowledge, b.Knowledge) {
			continue
		}
		conn, ok := profile.Connections[source.Connection]
		if !ok {
			return "", errors.New("pinned source connection revoked")
		}
		id, err := sourceAcquisitionIdentity(source, conn)
		if err == nil && b.AcquisitionID != "" && id == b.AcquisitionID {
			return domains.audience(b.ID, ""), nil
		}
	}
	return "", errors.New("knowledge catalog does not match acquisition")
}

func checkPrivateOwner(b Binding) error {
	if b.Knowledge != nil && b.Knowledge.Mode == management.SharedDomainTables {
		if !canonicalID(b.ID) || b.Table != declarations.InputTable(b.Knowledge.Audience) {
			return errors.New("shared graph owner mismatch")
		}
		return ValidateKnowledge(b.Knowledge, b.Knowledge.Audience)
	}
	if b.Knowledge == nil || b.Knowledge.Mode != management.PrivateSourceTables {
		return nil
	}
	k := b.Knowledge
	if !canonicalID(b.ID) || len(k.Entities) != 1 || b.Table != declarations.InputTable(k.Audience) || k.Entities[0].Namespace != declarations.AudiencePrefix(k.Audience)+"source/"+b.ID+"/"+k.Entities[0].Name+"/" || k.Entities[0].Table != declarations.EntityTable(k.Audience) {
		return errors.New("private graph owner mismatch")
	}
	return nil
}
