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
	// PreserveGroups aligns owners before enrollment. Unrelated pairs stay
	// independent and each existing group must be included in full.
	PreserveGroups bool                    `json:"preserve_groups,omitempty"`
	ManagedWorkers bool                    `json:"managed_workers,omitempty"`
	TenantID       string                  `json:"tenant_id"`
	GrantsTableID  uint64                  `json:"grants_table_id"`
	Generation     uint64                  `json:"generation"`
	Mode           string                  `json:"mode"`
	Worker         string                  `json:"worker"`
	Targets        []TenantPlacementTarget `json:"targets"`
	Text           bool                    `json:"text,omitempty"`
	Vector         bool                    `json:"vector,omitempty"`
	Promote        TenantWorkThresholds    `json:"promote,omitempty"`
	Demote         TenantWorkThresholds    `json:"demote,omitempty"`
	ColdWindows    uint8                   `json:"cold_windows,omitempty"`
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
	if p.PreserveGroups && (len(p.Targets) < 2 || p.Mode != "shared" && p.Mode != "dedicated") {
		return nil, errors.New("alignment requires multiple targets and an explicit owner")
	}
	switch p.Mode {
	case "shared", "dedicated", "observe", "automatic":
	case "indexes", "retire":
		if len(p.Targets) != 1 {
			return nil, errors.New("index copies and retirement require a single pair")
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

// TenantKeyRequest declares the mandatory owner policy. Wait for its
// serving generation before activating the table in the tenant profile.
func TenantKeyRequest(table, column string) (SQLRequest, error) {
	if !tenantIdentifier.MatchString(table) || !tenantIdentifier.MatchString(column) || table == migrationControl || column == "_id" {
		return SQLRequest{}, errors.New("invalid tenant table or key")
	}
	return SQLRequest{Statement: fmt.Sprintf(`ALTER TABLE "%s" SET TENANT KEY ("%s")`, table, column)}, nil
}

// TenantMigrationKeyRequest upgrades a table to the persistent scoped
// writer protocol. Wait for publication before starting the first job.
func TenantMigrationKeyRequest(table, column string) (SQLRequest, error) {
	req, err := TenantKeyRequest(table, column)
	if err != nil {
		return SQLRequest{}, err
	}
	req.Statement += " FOR MIGRATION"
	return req, nil
}

// TenantPlacementStatus separates requested placement from serving ownership.
type TenantPlacementStatus struct {
	Phase         string `json:"phase,omitempty"`
	BlockedAt     string `json:"blocked_at,omitempty"`
	BlockedReason string `json:"blocked_reason,omitempty"`
	RowsMoved     uint64 `json:"rows_moved,string,omitempty"`
	Root          uint64 `json:"root,string"`
	Target        uint64 `json:"target,string"`
	Generation    uint64 `json:"generation,string"`
	Mode          string `json:"mode"`
	Text          bool   `json:"text"`
	Vector        bool   `json:"vector"`
	Owner         string `json:"owner"`
	Epoch         uint64 `json:"epoch,string"`
}

// ShowTenantPlacement reads the complete placement group as a local operator.
func (c *AntflyClient) ShowTenantPlacement(ctx context.Context, tenant string) ([]TenantPlacementStatus, error) {
	return c.showTenantPlacement(ctx, tenant, 0)
}

// ShowTenantPlacementForRoot reads the complete group containing one logical
// source ID. Other independent plans for the same tenant are outside the read.
func (c *AntflyClient) ShowTenantPlacementForRoot(ctx context.Context, tenant string, root uint64) ([]TenantPlacementStatus, error) {
	if root == 0 {
		return nil, errors.New("placement status requires a source table ID")
	}
	return c.showTenantPlacement(ctx, tenant, root)
}

func (c *AntflyClient) showTenantPlacement(ctx context.Context, tenant string, root uint64) ([]TenantPlacementStatus, error) {
	if _, err := NewTenantPartition(tenant); err != nil {
		return nil, err
	}
	value, _ := json.Marshal(tenant)
	statement := "SHOW TENANT $1 PLACEMENT"
	if root != 0 {
		statement += " AT " + strconv.FormatUint(root, 10)
	}
	res, err := c.ExecuteSQL(ctx, SQLRequest{Statement: statement, Parameters: []json.RawMessage{value}})
	if err != nil {
		return nil, err
	}
	var raw string
	var result []TenantPlacementStatus
	if res == nil || res.CommandTag != "SHOW" || len(res.Columns) != 1 || res.Columns[0].Name != "placement" ||
		len(res.Rows) != 1 || len(res.Rows[0]) != 1 || json.Unmarshal(res.Rows[0][0], &raw) != nil || len(raw) > 8192 ||
		json.Unmarshal([]byte(raw), &result) != nil || len(result) < 1 || len(result) > 8 {
		return nil, errors.New("invalid tenant placement response")
	}
	var previous uint64
	for _, row := range result {
		switch row.Mode {
		case "automatic", "observe", "dedicated", "shared", "indexes", "retire":
		default:
			return nil, errors.New("invalid placement mode in response")
		}
		if row.Root <= previous || row.Target == 0 || row.Root == row.Target || row.Generation != result[0].Generation ||
			row.Mode != result[0].Mode || (row.Owner != "shared" && row.Owner != "dedicated") ||
			(row.Owner == "dedicated" && row.Epoch == 0) || (row.Mode == "indexes") != (row.Text || row.Vector) {
			return nil, errors.New("inconsistent tenant placement response")
		}
		previous = row.Root
	}
	if root != 0 && !slices.ContainsFunc(result, func(row TenantPlacementStatus) bool { return row.Root == root }) {
		return nil, ErrPlacementConflict
	}
	return result, nil
}

// SetTenantPlacement preserves the enrolled worker, thresholds and group.
// Success acknowledges the intent. Inspect the owner separately, including
// after a transport error. Pass nil to use the latest generation.
func (c *AntflyClient) SetTenantPlacement(ctx context.Context, tenant, mode string, expected *uint64) error {
	if _, err := NewTenantPartition(tenant); err != nil {
		return err
	}
	switch mode {
	case "shared", "dedicated", "automatic", "observe", "text", "vector", "indexes", "retire":
	default:
		return errors.New("unknown tenant placement mode")
	}
	value, _ := json.Marshal(tenant)
	statement := "ALTER TENANT $1 SET PLACEMENT = '" + mode + "'"
	if expected != nil {
		statement += " IF GENERATION " + strconv.FormatUint(*expected, 10)
	}
	res, err := c.ExecuteSQL(ctx, SQLRequest{Statement: statement, Parameters: []json.RawMessage{value}})
	if err != nil {
		return err
	}
	if res == nil || res.CommandTag != "ALTER TENANT" || res.MutationOutcome != "committed" {
		return errors.New("placement publication unconfirmed")
	}
	return nil
}

// TenantRekeyStatus describes one authenticated tenant's physical key conversion.
// A canceled conversion leaves mixed reads available. Only ready enables pruning.
type TenantRekeyStatus struct {
	MappingCount uint64 `json:"mapping_count,string"`
	// MappingBytes counts logical keys and values. Older jobs may have no byte counter.
	MappingBytes      *uint64 `json:"mapping_bytes,string"`
	MappingsRemoved   uint64  `json:"mappings_removed,string"`
	AcknowledgedAtMS  uint64  `json:"acknowledged_at_ms,string"`
	RetainUntilMS     uint64  `json:"retain_until_ms,string"`
	WriterVersion     uint8   `json:"writer_version"`
	LogicalPrimaryKey bool    `json:"logical_primary_key"`
	IDMapping         bool    `json:"id_mapping"`
	RowsScanned       uint64  `json:"rows_scanned,string"`
	LegacyRows        uint64  `json:"legacy_rows,string"`
	TableID           uint64  `json:"table_id,string"`
	Generation        uint64  `json:"generation,string"`
	Phase             string  `json:"phase"`
	BlockedAt         string  `json:"blocked_at,omitempty"`
	BlockedReason     string  `json:"blocked_reason"`
	RowsMoved         uint64  `json:"rows_moved,string"`
}

func rekeyRequest(tenant, table string) (SQLRequest, error) {
	if _, err := NewTenantPartition(tenant); err != nil {
		return SQLRequest{}, err
	}
	if !tenantIdentifier.MatchString(table) || table == migrationControl {
		return SQLRequest{}, errors.New("invalid migration table")
	}
	value, _ := json.Marshal(tenant)
	return SQLRequest{Statement: fmt.Sprintf(`SHOW TENANT $1 MIGRATION ON "%s"`, table), Parameters: []json.RawMessage{value}}, nil
}

// TenantWriterStatus describes the serving table policy, including the
// publication cut checked by the native SQL writer.
type TenantWriterStatus struct {
	TableID           uint64 `json:"table_id,string"`
	PolicyGeneration  uint64 `json:"policy_generation,string"`
	CatalogEpoch      uint64 `json:"catalog_epoch,string"`
	WriterVersion     uint8  `json:"writer_version"`
	LogicalPrimaryKey bool   `json:"logical_primary_key"`
}

// ShowTenantWriter requires an active barrier on the configured tenant column.
// It does not need a tenant, maintenance grant or migration ticket.
func (c *AntflyClient) ShowTenantWriter(ctx context.Context, table string) (TenantWriterStatus, error) {
	var status TenantWriterStatus
	if !tenantIdentifier.MatchString(table) || table == migrationControl {
		return status, errors.New("invalid migration table")
	}
	req := SQLRequest{Statement: fmt.Sprintf(`SHOW TENANT WRITER ON "%s"`, table)}
	err := c.migrationResult(ctx, req, &status)
	if err != nil {
		return TenantWriterStatus{}, err
	}
	if status.TableID == 0 || status.WriterVersion != 1 || status.PolicyGeneration == 0 || status.CatalogEpoch == 0 {
		return TenantWriterStatus{}, errors.New("inactive tenant writer")
	}
	return status, nil
}

// TenantMaintenanceCounters are cumulative on one process. Storage layers
// overlap. Sample each process separately and discard intervals with resets.
type TenantMaintenanceCounters struct {
	RaftCheckpointRecords  uint64 `json:"raft_checkpoint_records"`
	RaftCheckpointSize     uint64 `json:"raft_checkpoint_size"`
	RaftCheckpointTime     uint64 `json:"raft_checkpoint_time"`
	RaftCheckpointSnapshot uint64 `json:"raft_checkpoint_snapshot"`
	RaftCheckpointFlush    uint64 `json:"raft_checkpoint_flush"`
	RaftRetainedBytes      uint64 `json:"raft_retained_bytes"`
	RaftRetainedEntries    uint64 `json:"raft_retained_entries"`
	RaftReplayNS           uint64 `json:"raft_replay_ns"`
	RaftReplayBytes        uint64 `json:"raft_replay_bytes"`
	RaftFoldedRecords      uint64 `json:"raft_folded_records"`
	RaftIncrementalSyncs   uint64 `json:"raft_incremental_syncs"`
	RaftBytes              uint64 `json:"raft_bytes"`
	RaftCheckpointBytes    uint64 `json:"raft_checkpoint_bytes"`
	QuePaxaBytes           uint64 `json:"quepaxa_bytes"`
	WALPayloadBytes        uint64 `json:"wal_payload_bytes"`
	LSMWALBytes            uint64 `json:"lsm_wal_bytes"`
	FlushBytes             uint64 `json:"flush_bytes"`
	CompactionBytes        uint64 `json:"compaction_bytes"`
	ManifestBytes          uint64 `json:"manifest_bytes"`
	PostingBytes           uint64 `json:"posting_bytes"`
	TicketBytes            uint64 `json:"ticket_bytes"`
	MappedBytes            uint64 `json:"mapped_bytes"`
	Pages                  uint64 `json:"pages"`
	ReducedPages           uint64 `json:"reduced_pages"`
	Throttled              uint64 `json:"throttled"`
	Retries                uint64 `json:"retries"`
	Rows                   uint64 `json:"rows"`
}

func (c *AntflyClient) ShowTenantMaintenance(ctx context.Context) (TenantMaintenanceCounters, error) {
	var counters TenantMaintenanceCounters
	err := c.readControl(ctx, SQLRequest{Statement: "SHOW TENANT MAINTENANCE"}, "maintenance", &counters, 2048)
	return counters, err
}

func (c *AntflyClient) migrationResult(ctx context.Context, req SQLRequest, dest any) error {
	return c.readMigration(ctx, req, dest, 2048)
}

func (c *AntflyClient) readMigration(ctx context.Context, req SQLRequest, dest any, maxBytes int) error {
	return c.readControl(ctx, req, "migration", dest, maxBytes)
}

func (c *AntflyClient) readControl(ctx context.Context, req SQLRequest, column string, dest any, maxBytes int) error {
	result, err := c.ExecuteSQL(ctx, req)
	if err != nil {
		return err
	}
	var raw string
	if result == nil || result.CommandTag != "SHOW" || len(result.Columns) != 1 || result.Columns[0].Name != column || len(result.Rows) != 1 || len(result.Rows[0]) != 1 || json.Unmarshal(result.Rows[0][0], &raw) != nil || len(raw) > maxBytes || jsonv2.Unmarshal([]byte(raw), dest) != nil {
		return errors.New("invalid tenant migration result")
	}
	return nil
}

func (c *AntflyClient) ShowTenantMigration(ctx context.Context, tenant, table string) (TenantRekeyStatus, error) {
	var s TenantRekeyStatus
	req, err := rekeyRequest(tenant, table)
	if err != nil {
		return s, err
	}
	if err = c.migrationResult(ctx, req, &s); err != nil {
		return TenantRekeyStatus{}, err
	}
	if s.TableID == 0 || (s.Phase == "idle") != (s.Generation == 0) {
		return TenantRekeyStatus{}, errors.New("invalid tenant migration status")
	}
	switch s.Phase {
	case "idle", "queued", "inspecting", "checked", "copying", "validating", "ready", "canceled":
		return s, nil
	default:
		return TenantRekeyStatus{}, errors.New("unknown tenant migration phase")
	}
}

// TenantKeyMapping is operator-only. A nil NewID means no move was
// recorded, including when the key was already scoped.
type TenantKeyMapping struct {
	TableID uint64  `json:"table_id,string"`
	NewID   *string `json:"new_id"`
}

func (c *AntflyClient) LookupTenantMigrationKey(ctx context.Context, tenant, table, old string) (TenantKeyMapping, error) {
	var m TenantKeyMapping
	req, err := rekeyRequest(tenant, table)
	if err != nil {
		return m, err
	}
	if len(old) == 0 || len(old) > 4096 || !utf8.ValidString(old) {
		return m, errors.New("invalid legacy key")
	}
	req.Statement += " KEY $2"
	key, _ := json.Marshal(old)
	req.Parameters = append(req.Parameters, key)
	// Missing new_id is an incomplete response. An explicit null clears
	// this sentinel and represents an absent mapping.
	m.NewID = new(string)
	if err = c.migrationResult(ctx, req, &m); err != nil {
		return TenantKeyMapping{}, err
	}
	part, _ := NewTenantPartition(tenant)
	if m.TableID == 0 || (m.NewID != nil && !validArchiveKey(part, *m.NewID)) {
		return TenantKeyMapping{}, errors.New("invalid tenant key mapping")
	}
	return m, nil
}

// TenantMappingPage is one bounded page of a completed migration. Persist Next
// only after durably consuming the page. An empty Next terminates the export.
type TenantMappingPage struct {
	TableID    uint64                `json:"table_id,string"`
	Generation uint64                `json:"generation,string"`
	Mappings   []TenantIDTranslation `json:"mappings"`
	PageBytes  uint64                `json:"page_bytes,string"`
	Next       string                `json:"next"`
}

type TenantIDTranslation struct {
	Old string `json:"old"`
	New string `json:"new"`
}

// ExportTenantMappings reads a stable, generation-fenced page. Start with
// an empty cursor. A change to retention or collection invalidates cursors.
func (c *AntflyClient) ExportTenantMappings(ctx context.Context, tenant, table string, tableID, generation uint64, cursor string) (TenantMappingPage, error) {
	var page TenantMappingPage
	req, err := rekeyRequest(tenant, table)
	if err != nil {
		return page, err
	}
	invalid := errors.New("invalid tenant mapping page")
	if tableID == 0 || generation == 0 || len(cursor) > 512 || !utf8.ValidString(cursor) {
		return page, invalid
	}
	req.Statement += fmt.Sprintf(" MAPPINGS $2 AT %d IF GENERATION %d", tableID, generation)
	after, _ := json.Marshal(cursor)
	req.Parameters = append(req.Parameters, after)
	if err = c.readMigration(ctx, req, &page, 1<<20); err != nil {
		return TenantMappingPage{}, err
	}
	n := len(page.Mappings)
	if page.TableID != tableID || page.Generation != generation || page.Mappings == nil || n > 32 || (n == 0) != (page.Next == "") || (n == 0) != (page.PageBytes == 0) || len(page.Next) > 512 || (n > 0 && page.Next <= cursor) {
		return TenantMappingPage{}, invalid
	}
	part, _ := NewTenantPartition(tenant)
	seen := make(map[string]bool, n)
	for _, m := range page.Mappings {
		if len(m.Old) == 0 || len(m.Old) > 4096 || seen[m.Old] || !validArchiveKey(part, m.New) {
			return TenantMappingPage{}, invalid
		}
		seen[m.Old] = true
	}
	return page, nil
}

// AcknowledgeTenantMappings confirms external references have been translated.
// The positive retention interval begins at the server's acknowledgement.
func (c *AntflyClient) AcknowledgeTenantMappings(ctx context.Context, tenant, table string, tableID, generation, retentionSeconds uint64) error {
	if retentionSeconds == 0 {
		return errors.New("a positive retention interval is required")
	}
	return c.mappingDecision(ctx, tenant, table, tableID, generation, fmt.Sprintf("'acknowledged' RETAIN %d", retentionSeconds))
}

// CollectTenantMappings removes at most one page. Re-read status after every
// request, including after timeouts, before deciding whether to collect more.
func (c *AntflyClient) CollectTenantMappings(ctx context.Context, tenant, table string, tableID, generation uint64) error {
	return c.mappingDecision(ctx, tenant, table, tableID, generation, "'collect'")
}

func (c *AntflyClient) mappingDecision(ctx context.Context, tenant, table string, tableID, generation uint64, action string) error {
	req, err := rekeyRequest(tenant, table)
	if err != nil {
		return err
	}
	if tableID == 0 || generation == 0 {
		return errors.New("mapping decisions require a table and generation")
	}
	req.Statement = fmt.Sprintf(`ALTER TENANT $1 SET MIGRATION ON "%s" = %s AT %d IF GENERATION %d`, table, action, tableID, generation)
	return c.commitTenantMigration(ctx, req)
}

// SetTenantMigration starts or resumes a job using a separately authorized
// worker. For cancellation pass "canceled" and an empty worker. An uncertain
// result must be reconciled by reading the generation before retrying.
// This addresses the current relation by name. Use SetTenantMigrationAt when
// the decision depends on a particular physical table.
func (c *AntflyClient) SetTenantMigration(ctx context.Context, tenant, table, state, worker string, expected uint64) error {
	return c.setTenantMigration(ctx, tenant, table, state, worker, 0, expected)
}

// SetTenantMigrationAt requires both the approved physical table and the
// observed generation. Never fall back to name-only SQL on a rejected pin.
func (c *AntflyClient) SetTenantMigrationAt(ctx context.Context, tenant, table, state, worker string, tableID, expected uint64) error {
	if tableID == 0 {
		return ErrPlacementConflict
	}
	return c.setTenantMigration(ctx, tenant, table, state, worker, tableID, expected)
}

func (c *AntflyClient) setTenantMigration(ctx context.Context, tenant, table, state, worker string, tableID, expected uint64) error {
	req, err := rekeyRequest(tenant, table)
	if err != nil {
		return err
	}
	if (state != "preflight" && state != "running" && state != "running_mapped" && state != "canceled") || state == "canceled" && worker != "" || (expected == 0 && worker == "") {
		return errors.New("invalid migration state")
	}
	req.Statement = fmt.Sprintf(`ALTER TENANT $1 SET MIGRATION ON "%s" = '%s'`, table, state)
	if worker != "" {
		kind, name, _ := strings.Cut(worker, ":")
		if (kind != "basic" && kind != "api-key") || name == "" || len(worker) > 256 || !utf8.ValidString(worker) || strings.ContainsAny(worker, "\x00'\\\r\n") {
			return errors.New("invalid migration worker")
		}
		req.Statement += " USING '" + worker + "'"
	}
	if tableID != 0 {
		req.Statement += fmt.Sprintf(" AT %d", tableID)
	}
	req.Statement += fmt.Sprintf(" IF GENERATION %d", expected)
	return c.commitTenantMigration(ctx, req)
}

func (c *AntflyClient) commitTenantMigration(ctx context.Context, req SQLRequest) error {
	response, err := c.ExecuteSQL(ctx, req)
	if err != nil {
		return err
	}
	if response == nil || response.CommandTag != "ALTER TENANT" || response.MutationOutcome != "committed" {
		return errors.New("migration publication unconfirmed")
	}
	return nil
}

// prepare resolves membership from the same version-checked rows we update.
// A retry can follow an uncertain publication. Preserve a group even if it
// was established by that very attempt.
func (r *placementRequest) prepare(raw []byte, preserve bool) (bool, error) {
	if raw == nil {
		if preserve {
			r.Members = nil
		}
		return true, nil
	}
	var prior placementRequest
	if len(raw) > 4096 || jsonv2.Unmarshal(raw, &prior, jsonv2.RejectUnknownMembers(true)) != nil ||
		prior.Root != r.Root || prior.Target != r.Target || prior.Generation == 0 || prior.Generation > r.Generation {
		return false, ErrPlacementConflict
	}
	if preserve {
		found := len(prior.Members) == 0
		for i, member := range prior.Members {
			if !slices.Contains(r.Members, member) || i > 0 && member.Root <= prior.Members[i-1].Root {
				return false, ErrPlacementConflict
			}
			found = found || member.Root == r.Root
		}
		if !found || len(prior.Members) == 1 {
			return false, ErrPlacementConflict
		}
		r.Members = prior.Members
	}
	if prior.Generation < r.Generation {
		if preserve {
			return true, nil
		}
		// A higher generation may add relations, but rewriting just part
		// of a group would strand every omitted member on the old plan.
		for _, old := range prior.Members {
			if !slices.ContainsFunc(r.Members, func(m placementMember) bool {
				return old.Root == m.Root && old.Target == m.Target
			}) {
				return false, ErrPlacementConflict
			}
		}
		return true, nil
	}
	a, _ := json.Marshal(prior)
	b, _ := json.Marshal(r)
	if !bytes.Equal(a, b) {
		return false, ErrPlacementConflict
	}
	return false, nil
}

// Each group must start on one side of the handoff. Observe all fences
// (including absence) even when the operator is aligning separate groups.
func (p TenantPlacementPlan) checkOwners(ctx context.Context, tx *Transaction, reader *TenantMigration, prefix string, groups map[uint64][]placementMember) error {
	sharedOnly := p.Mode == "indexes" || p.Mode == "retire"
	if !sharedOnly && len(p.Targets) == 1 {
		return nil
	}
	dedicated := make(map[uint64]bool, len(p.Targets))
	for _, t := range p.Targets {
		raw, err := reader.read(ctx, tx, migrationControl, fmt.Sprintf("c1/%d/%shandoff", t.Root, prefix))
		if err != nil {
			return err
		}
		var owner struct {
			Partition uint64 `json:"partition"`
			Target    uint64 `json:"target"`
			Epoch     uint64 `json:"epoch"`
		}
		if raw != nil && (len(raw) > 1024 || jsonv2.Unmarshal(raw, &owner) != nil || owner.Epoch == 0 ||
			owner.Partition != t.Target || owner.Target != t.Root && owner.Target != t.Target) {
			return ErrPlacementConflict
		}
		leader := t.Root
		if members := groups[t.Root]; len(members) != 0 {
			leader = members[0].Root
		}
		active := owner.Target == t.Target
		if other, seen := dedicated[leader]; active && sharedOnly || seen && active != other {
			return ErrPlacementConflict
		}
		dedicated[leader] = active
	}
	return nil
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
	groups := make(map[uint64][]placementMember, len(p.Targets))
	scope, err := NewTenantPartition(p.TenantID)
	if err != nil {
		return err
	}
	for _, target := range p.Targets {
		key := fmt.Sprintf("c1/%d/%splacement", target.Root, scope.prefix)
		req := requests[key]
		raw, err := reader.read(ctx, tx, migrationControl, key)
		if err != nil {
			return err
		}
		change, err := req.prepare(raw, p.PreserveGroups)
		if err != nil {
			return err
		}
		groups[req.Root] = req.Members
		if p.ManagedWorkers {
			id := fmt.Sprintf("w1/%d/%sstate", req.Root, scope.prefix)
			prior, err := reader.read(ctx, tx, migrationControl, id)
			if err != nil {
				return err
			}
			if prior != nil {
				var task struct {
					Generation uint64 `json:"generation"`
					Root       uint64 `json:"root"`
					Target     uint64 `json:"target"`
					Worker     string `json:"worker"`
					Source     string `json:"source"`
				}
				if json.Unmarshal(prior, &task) != nil || task.Root != req.Root || task.Target != req.Target || task.Generation == 0 || task.Generation > req.Generation || task.Generation == req.Generation && (task.Source != target.Source || task.Worker != req.Worker) {
					return ErrPlacementConflict
				}
				if task.Generation == req.Generation {
					if change {
						return ErrPlacementConflict
					}
					continue
				}
			}
			docs[id] = map[string]any{"root": req.Root, "target": req.Target, "generation": req.Generation, "worker": req.Worker, "source": target.Source}
			docs["jq/"+id] = map[string]any{"pending": true}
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
	if p.PreserveGroups {
		// A partial or inconsistent prior group must never be split by
		// recovery, even when the requested goal is already published.
		for _, members := range groups {
			for _, member := range members {
				if !slices.Equal(groups[member.Root], members) {
					return ErrPlacementConflict
				}
			}
		}
	}
	if len(docs) == 0 {
		return nil
	}
	if err := p.checkOwners(ctx, tx, &reader, scope.prefix, groups); err != nil {
		return err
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
