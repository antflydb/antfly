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

// KnowledgeDomain is operator policy, never a source or request attribute.
// Each source is an independently authorized input. A shared group uses
// one physical pair and recipe with separate tenant/audience key ranges.
type KnowledgeDomain struct {
	SharedGroup   string `json:"shared_group,omitempty"`
	SourceID      string `json:"source_id"`
	TenantID      string `json:"tenant_id"`
	AudienceID    string `json:"audience_id"`
	AcquisitionID string `json:"acquisition_id"`
	BindingDigest string `json:"binding_digest"`
}

func (d KnowledgeDomain) identity() (string, error) {
	if !canonicalID(d.SourceID) || !validBindingName(d.TenantID) || !validBindingName(d.AudienceID) || len(d.TenantID) > 256 || len(d.AudienceID) > 256 {
		return "", errors.New("invalid knowledge domain")
	}
	if d.SharedGroup != "" {
		if !validBindingName(d.SharedGroup) || len(d.SharedGroup) > 256 {
			return "", errors.New("invalid shared knowledge group")
		}
		group := sha256.Sum256([]byte(d.SharedGroup))
		witness, _ := json.Marshal([]string{"antfly-shared-domain-v1", d.SharedGroup, d.TenantID, d.AudienceID})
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
	if len(domains) > 1000 || len(domains) > 0 && legacy != "" {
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
