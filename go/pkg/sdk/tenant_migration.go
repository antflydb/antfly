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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
	jsonv2 "github.com/go-json-experiment/json"
)

// TenantMigrationPlan covers a complete, immutable assignment of legacy
// document keys to tenant-local keys. Reserve keys for new writes in advance.
// Keep the source, empty target and tenant_grants private, prohibit concurrent
// DDL. Use FenceAndSeal to freeze a dedicated source or drain direct writers
// before ReconcileAndSeal and keep them fenced through cutover.
type TenantMigrationPlan struct {
	Source        string
	SourceID      uint64
	Target        string
	TargetID      uint64
	GrantsTableID uint64
	Column        string
	Owners        map[string]TenantMigrationOwner
}

type TenantMigrationOwner struct {
	TenantID string `json:"tenant_id"`
	LocalID  string `json:"local_id"`
}

type TenantMigrationProgress struct {
	Plan     string `json:"plan"`
	Next     int    `json:"next"`
	Sequence uint64 `json:"sequence"`
	Sealed   bool   `json:"sealed"`
}

type migrationEntry struct {
	key, dest, tenant string
}

// TenantMigration coordinates a bounded copy and concurrent trusted writers
// using a durable control row. It never grants privileges or switches readers.
type TenantMigration struct {
	client      *AntflyClient
	spec        TenantMigrationPlan
	rows        []migrationEntry
	key, digest string
}

const migrationControl = "tenant_grants"

// TenantMigration compiles an immutable plan. Reopen the same plan on
// restart and call Progress before resuming. Changing a binding or owner
// invalidates the control record.
func (c *AntflyClient) TenantMigration(spec TenantMigrationPlan) (*TenantMigration, error) {
	if spec.Column == "" {
		spec.Column = "tenant_id"
	}
	if !tenantIdentifier.MatchString(spec.Column) || strings.HasPrefix(spec.Column, "_") || !tenantIdentifier.MatchString(spec.Source) || !tenantIdentifier.MatchString(spec.Target) || spec.Source == spec.Target || spec.Source == migrationControl || spec.Target == migrationControl ||
		spec.SourceID == 0 || spec.TargetID == 0 || spec.GrantsTableID == 0 || spec.SourceID == spec.TargetID || spec.SourceID == spec.GrantsTableID || spec.TargetID == spec.GrantsTableID || len(spec.Owners) == 0 {
		return nil, errors.New("invalid tenant migration bindings")
	}
	m := &TenantMigration{client: c, key: fmt.Sprintf("m1/%d", spec.SourceID)}
	seen := make(map[string]bool, len(spec.Owners))
	for key, owner := range spec.Owners {
		p, err := NewTenantPartition(owner.TenantID)
		if err != nil || !tenantKeyValid(key) || !tenantKeyValid(owner.LocalID) {
			return nil, errors.New("invalid migration key or owner")
		}
		dest, err := p.Key(owner.LocalID)
		if err != nil || seen[dest] {
			return nil, errors.New("duplicate migration destination")
		}
		seen[dest] = true
		m.rows = append(m.rows, migrationEntry{key, dest, owner.TenantID})
	}
	sort.Slice(m.rows, func(i, j int) bool { return m.rows[i].key < m.rows[j].key })
	raw, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	m.digest = fmt.Sprintf("%x", sha256.Sum256(raw))
	spec.Owners = nil
	m.spec = spec
	return m, nil
}

func (m *TenantMigration) verifyTables(ctx context.Context) error {
	for name, id := range map[string]uint64{m.spec.Source: m.spec.SourceID, m.spec.Target: m.spec.TargetID, migrationControl: m.spec.GrantsTableID} {
		table, err := m.client.GetTable(ctx, name)
		if err != nil {
			return err
		}
		if table.TableId != strconv.FormatUint(id, 10) {
			return errors.New("migration table identity changed")
		}
	}
	return nil
}

func observeMigrationKey(tx *Transaction, table, key string, version uint64) {
	if tx == nil {
		return
	} // Source already frozen by owner policy.
	tx.readSet = append(tx.readSet, oapi.TransactionReadItem{Table: table, Key: key, Version: strconv.FormatUint(version, 10)})
}

// Preserve JSON numbers across the raw lookup and the transaction builder.
// Every absence, including a delete before its copy step, is conditional.
func (m *TenantMigration) read(ctx context.Context, tx *Transaction, table, key string) ([]byte, error) {
	resp, err := m.client.client.LookupKey(ctx, table, key, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		observeMigrationKey(tx, table, key, 0)
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("migration lookup returned %d", resp.StatusCode)
	}
	v, err := strconv.ParseUint(resp.Header.Get("X-Antfly-Version"), 10, 64)
	if err != nil || v == 0 {
		return nil, errors.New("migration lookup has no primary version")
	}
	raw, overflow, err := readLimitedBody(resp.Body, 2<<20)
	if err != nil || overflow || len(raw) == 0 {
		return nil, errors.New("invalid migration row size")
	}
	observeMigrationKey(tx, table, key, v)
	return raw, nil
}

func (m *TenantMigration) state(ctx context.Context, tx *Transaction) (TenantMigrationProgress, error) {
	var s TenantMigrationProgress
	if err := m.verifyTables(ctx); err != nil {
		return s, err
	}
	raw, err := m.read(ctx, tx, migrationControl, m.key)
	if err != nil {
		return s, err
	}
	// Missing or null fields cannot imply a zero cursor or reopen a seal.
	var record struct {
		Plan     string `json:"plan"`
		Sequence uint64 `json:"sequence"`
		Next     *int   `json:"next"`
		Sealed   *bool  `json:"sealed"`
	}
	if jsonv2.Unmarshal(raw, &record, jsonv2.RejectUnknownMembers(true)) != nil || record.Next == nil || record.Sealed == nil {
		return s, errors.New("incomplete migration checkpoint")
	}
	s = TenantMigrationProgress{Plan: record.Plan, Sequence: record.Sequence, Next: *record.Next, Sealed: *record.Sealed}
	if s.Plan != m.digest || s.Sequence == 0 || s.Next < 0 || s.Next > len(m.rows) || s.Sealed && s.Next != len(m.rows) {
		return TenantMigrationProgress{}, errors.New("missing or incompatible migration checkpoint")
	}
	return s, nil
}

func (m *TenantMigration) Progress(ctx context.Context) (TenantMigrationProgress, error) {
	return m.state(ctx, m.client.NewTransaction())
}

func (m *TenantMigration) commit(ctx context.Context, tx *Transaction, s TenantMigrationProgress, writes map[string]BatchRequest) (TenantMigrationProgress, error) {
	s.Sequence++
	if s.Sequence == 0 {
		return TenantMigrationProgress{}, errors.New("migration sequence exhausted")
	}
	control := map[string]any{"plan": s.Plan, "next": s.Next, "sequence": s.Sequence, "sealed": s.Sealed}
	writes[migrationControl] = BatchRequest{Inserts: map[string]any{m.key: control}, SyncLevel: SyncLevelWrite}
	result, err := tx.Commit(ctx, writes)
	if err != nil {
		return TenantMigrationProgress{}, err
	}
	// A durable decision with outstanding propagation can be reconciled
	// by reading every affected primary and the new checkpoint. Never
	// resubmit an uncertain write or treat a repair requirement as success.
	if result.Status == "committed_recovery_pending" || result.Status == "committed_visibility_pending" {
		// A coordinator can still be recovering the other participant when
		// the first primary becomes readable. Bound observation by the caller
		// and back off between passes over the complete set of images.
		confirm, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for delay := 100 * time.Millisecond; confirm.Err() == nil; delay = min(2*delay, time.Second) {
			if m.visible(confirm, s, writes) {
				return s, nil
			}
			select {
			case <-confirm.Done():
			case <-time.After(delay):
			}
		}
	}
	if result.Status != "committed" {
		return TenantMigrationProgress{}, fmt.Errorf("migration transaction %s at sequence %d, check progress before resuming", result.Status, s.Sequence)
	}
	return s, nil
}

func sameMigrationImage(raw []byte, want any) bool {
	canonical := func(b []byte) ([]byte, error) {
		if !json.Valid(b) {
			return nil, errors.New("invalid migration image")
		}
		d := json.NewDecoder(bytes.NewReader(b))
		d.UseNumber()
		var obj map[string]any
		if err := d.Decode(&obj); err != nil {
			return nil, err
		}
		return json.Marshal(obj)
	}
	expected, err := json.Marshal(want)
	if err != nil {
		return false
	}
	a, err := canonical(expected)
	if err != nil {
		return false
	}
	b, err := canonical(raw)
	return err == nil && bytes.Equal(a, b)
}

func (m *TenantMigration) visible(ctx context.Context, expected TenantMigrationProgress, writes map[string]BatchRequest) bool {
	current, err := m.Progress(ctx)
	if err != nil || current != expected {
		return false
	}
	tx := m.client.NewTransaction()
	for table, batch := range writes {
		if table == migrationControl {
			continue
		}
		for key, image := range batch.Inserts {
			raw, err := m.read(ctx, tx, table, key)
			if err != nil || !sameMigrationImage(raw, image) {
				return false
			}
		}
		for _, key := range batch.Deletes {
			raw, err := m.read(ctx, tx, table, key)
			if err != nil || raw != nil {
				return false
			}
		}
	}
	current, err = m.Progress(ctx)
	return err == nil && current == expected
}

// Begin creates the control row only if absent. Finish draining old writers
// before calling it. It never resets an existing or completed migration.
func (m *TenantMigration) Begin(ctx context.Context) (TenantMigrationProgress, error) {
	if err := m.verifyTables(ctx); err != nil {
		return TenantMigrationProgress{}, err
	}
	tx := m.client.NewTransaction()
	observeMigrationKey(tx, migrationControl, m.key, 0)
	return m.commit(ctx, tx, TenantMigrationProgress{Plan: m.digest}, map[string]BatchRequest{})
}

func (m *TenantMigration) images(row migrationEntry, raw []byte) (map[string]any, map[string]any, error) {
	var fields map[string]json.RawMessage
	if len(raw) > 2<<20 || jsonv2.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, nil, errors.New("expected a plain JSON migration document")
	}
	old := make(map[string]any, len(fields))
	next := make(map[string]any, len(fields)+1)
	for name, field := range fields {
		if name == "" || name[0] == '_' || name == "audience_id" || name == "evidence_id" {
			return nil, nil, errors.New("reserved or audience field in migration document")
		}
		if name == m.spec.Column || name == "tenant_id" {
			var owner string
			if json.Unmarshal(field, &owner) != nil || owner != row.tenant {
				return nil, nil, errors.New("conflicting migration owner")
			}
		}
		old[name], next[name] = field, field
	}
	next[m.spec.Column] = row.tenant
	return old, next, nil
}

// Copy advances a sorted prefix in a single conditional transaction. A
// competing Write, Delete or Copy invalidates the old checkpoint.
func (m *TenantMigration) Copy(ctx context.Context, limit int) (TenantMigrationProgress, error) {
	if limit < 1 || limit > 128 {
		return TenantMigrationProgress{}, errors.New("invalid migration batch size")
	}
	tx := m.client.NewTransaction()
	s, err := m.state(ctx, tx)
	if err != nil {
		return TenantMigrationProgress{}, err
	}
	if s.Sealed || s.Next == len(m.rows) {
		return s, nil
	}
	writes := map[string]BatchRequest{}
	inserts := map[string]any{}
	end := min(s.Next+limit, len(m.rows))
	for _, row := range m.rows[s.Next:end] {
		raw, err := m.read(ctx, tx, m.spec.Source, row.key)
		if err != nil {
			return TenantMigrationProgress{}, err
		}
		observeMigrationKey(tx, m.spec.Target, row.dest, 0)
		if raw == nil {
			continue
		}
		_, doc, err := m.images(row, raw)
		if err != nil {
			return TenantMigrationProgress{}, err
		}
		inserts[row.dest] = doc
	}
	if len(inserts) > 0 {
		writes[m.spec.Target] = BatchRequest{Inserts: inserts, SyncLevel: SyncLevelWrite}
	}
	s.Next = end
	return m.commit(ctx, tx, s, writes)
}

// Write accepts a complete replacement image, including for a reserved
// insert. Once a key has been copied it updates both copies atomically.
func (m *TenantMigration) Write(ctx context.Context, key string, raw json.RawMessage) (TenantMigrationProgress, error) {
	if len(raw) == 0 {
		return TenantMigrationProgress{}, errors.New("missing migration document")
	}
	return m.change(ctx, key, raw)
}

func (m *TenantMigration) Delete(ctx context.Context, key string) (TenantMigrationProgress, error) {
	return m.change(ctx, key, nil)
}

func (m *TenantMigration) change(ctx context.Context, key string, raw json.RawMessage) (TenantMigrationProgress, error) {
	i := sort.Search(len(m.rows), func(i int) bool { return m.rows[i].key >= key })
	if i == len(m.rows) || m.rows[i].key != key {
		return TenantMigrationProgress{}, errors.New("unassigned migration key")
	}
	tx := m.client.NewTransaction()
	s, err := m.state(ctx, tx)
	if err != nil {
		return TenantMigrationProgress{}, err
	}
	if s.Sealed {
		return TenantMigrationProgress{}, errors.New("legacy writes sealed")
	}
	row := m.rows[i]
	old := BatchRequest{Deletes: []string{key}, SyncLevel: SyncLevelWrite}
	next := BatchRequest{Deletes: []string{row.dest}, SyncLevel: SyncLevelWrite}
	if raw != nil {
		src, dst, err := m.images(row, raw)
		if err != nil {
			return TenantMigrationProgress{}, err
		}
		old = BatchRequest{Inserts: map[string]any{key: src}, SyncLevel: SyncLevelWrite}
		next = BatchRequest{Inserts: map[string]any{row.dest: dst}, SyncLevel: SyncLevelWrite}
	}
	writes := map[string]BatchRequest{m.spec.Source: old}
	if i < s.Next {
		writes[m.spec.Target] = next
	}
	return m.commit(ctx, tx, s, writes)
}

// Seal prevents further participating writes once every assignment has
// been processed. Verify ownership and install policies before routing
// tenant traffic to the target. Keep the sealed checkpoint permanently.
func (m *TenantMigration) Seal(ctx context.Context) (TenantMigrationProgress, error) {
	tx := m.client.NewTransaction()
	s, err := m.state(ctx, tx)
	if err != nil {
		return TenantMigrationProgress{}, err
	}
	if s.Sealed {
		return s, nil
	}
	if s.Next != len(m.rows) {
		return TenantMigrationProgress{}, errors.New("migration is incomplete")
	}
	s.Sealed = true
	return m.commit(ctx, tx, s, map[string]BatchRequest{})
}

var errMigrationFenceUnavailable = errors.New("migration fence unavailable")

// SourceFence returns the verified publication state for a private source.
// A filtered fence permits migration of visible images only. A missing
// image in this state stops reconciliation, including any deletion.
func (m *TenantMigration) SourceFence(ctx context.Context) (string, error) {
	id, _ := json.Marshal(strconv.FormatUint(m.spec.SourceID, 10))
	name, _ := json.Marshal(m.spec.Source)
	req := SQLRequest{Statement: "SHOW TENANT MIGRATION FENCE $1 ON $2", Parameters: []json.RawMessage{id, name}}
	// Only repeat the read. A successful DDL may precede a temporary
	// metadata outage, and FenceAndSeal must retain its issuedFrom state.
	res, err := m.client.ExecuteSQL(ctx, req)
	for delay := 100 * time.Millisecond; delay <= 800*time.Millisecond && errors.Is(err, errMigrationFenceUnavailable); delay *= 2 {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(delay):
		}
		res, err = m.client.ExecuteSQL(ctx, req)
	}
	if err != nil {
		return "", err
	}
	var status string
	if len(res.Columns) != 1 || res.Columns[0].Name != "migration_fence" || len(res.Rows) != 1 || len(res.Rows[0]) != 1 || json.Unmarshal(res.Rows[0][0], &status) != nil {
		return "", errors.New("invalid source fence result")
	}
	switch status {
	case "unprotected", "staged", "protected", "changes_blocked", "installing", "fenced", "filtered_fenced":
		return status, nil
	default:
		return "", errors.New("unknown source fence state")
	}
}

// A submitted policy change must be observed on the original physical
// table before the next step. A transport error can follow a successful
// publication. Never submit the same DDL twice to resolve uncertainty.
func fenceAdvanced(from, to string) bool {
	switch from {
	case "unprotected":
		return to == "staged"
	case "staged":
		return to == "fenced" || to == "filtered_fenced"
	case "protected":
		return to == "changes_blocked"
	case "changes_blocked":
		return to == "fenced" || to == "filtered_fenced"
	default:
		return false
	}
}

// FenceAndSeal makes the *entire* source read-only, including keys outside
// the manifest. Existing active policies stay in place. On a protected
// source, Begin can be followed immediately by FenceAndSeal.
// Keep the manifest complete, the target private and concurrent DDL disabled.
// The policy remains installed after errors. Retry with the same plan to
// resume an interrupted publication or restart the final reconciliation.
func (m *TenantMigration) FenceAndSeal(ctx context.Context) (TenantMigrationProgress, error) {
	s, err := m.Progress(ctx)
	if err != nil {
		return s, err
	}
	source := `"` + m.spec.Source + `"`
	var issuedFrom string
	var submitErr error
	for {
		status, err := m.SourceFence(ctx)
		if err != nil {
			return s, errors.Join(submitErr, err)
		}
		if issuedFrom != "" && status != "installing" {
			if !fenceAdvanced(issuedFrom, status) {
				if submitErr != nil {
					return s, submitErr
				}
				return s, fmt.Errorf("unexpected source fence transition from %s to %s", issuedFrom, status)
			}
			issuedFrom, submitErr = "", nil
		}
		if s.Sealed {
			if status != "fenced" && status != "filtered_fenced" {
				return s, errors.New("sealed migration has no verified source fence")
			}
			return s, nil
		}
		var ddl string
		switch status {
		case "unprotected":
			ddl = "CREATE POLICY antfly_migration_read_only ON " + source + " AS PERMISSIVE FOR SELECT TO PUBLIC USING (true)"
		case "staged":
			ddl = "ALTER TABLE " + source + " ENABLE ROW LEVEL SECURITY"
		case "protected":
			ddl = "CREATE POLICY antfly_migration_stop_changes ON " + source + " AS RESTRICTIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (false)"
		case "changes_blocked":
			ddl = "CREATE POLICY antfly_migration_stop_delete ON " + source + " AS RESTRICTIVE FOR DELETE TO PUBLIC USING (false)"
		case "installing":
			select {
			case <-ctx.Done():
				return s, errors.Join(submitErr, ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
			continue
		case "fenced", "filtered_fenced":
			for start := 0; start < len(m.rows); start += 128 {
				if start != 0 {
					current, err := m.SourceFence(ctx)
					if err != nil {
						return s, err
					}
					if current != status {
						return s, errors.New("source fence changed")
					}
				}
				end := min(start+128, len(m.rows))
				s, err = m.reconcile(ctx, start, end, end == len(m.rows), status)
				if err != nil {
					return s, err
				}
			}
			return s, nil
		default:
			return s, errors.New("unrecognized source fence")
		}
		issuedFrom = status
		_, submitErr = m.client.ExecuteSQL(ctx, SQLRequest{Statement: ddl})
		var failure *SQLExecutionError
		if errors.As(submitErr, &failure) && (failure.CatalogReceipt != nil || failure.Diagnostic.Code == "42501") {
			return s, submitErr
		}
	}
}

// ReconcileAndSeal repairs the target after an online copy with legacy
// writers. Stop and drain direct source writes before calling and keep the
// source fenced. Participating Write and Delete continue to use the same
// checkpoint until sealed. Every page observes both images and the control
// row in the repair transaction. Restart a failed pass from the beginning.
func (m *TenantMigration) ReconcileAndSeal(ctx context.Context) (TenantMigrationProgress, error) {
	for start := 0; ; start += 128 {
		end := min(start+128, len(m.rows))
		s, err := m.reconcile(ctx, start, end, end == len(m.rows), "")
		if err != nil || s.Sealed {
			return s, err
		}
	}
}

// Reconcile refreshes a copied range while direct legacy writers are live.
// A writer can make a page stale again. Always run ReconcileAndSeal once
// direct writers have drained, even if a full online pass has completed.
func (m *TenantMigration) Reconcile(ctx context.Context, start, limit int) (TenantMigrationProgress, error) {
	if start < 0 || start >= len(m.rows) || limit < 1 || limit > 128 {
		return TenantMigrationProgress{}, errors.New("invalid reconciliation range")
	}
	return m.reconcile(ctx, start, min(start+limit, len(m.rows)), false, "")
}

func (m *TenantMigration) reconcile(ctx context.Context, start, end int, seal bool, fence string) (TenantMigrationProgress, error) {
	fenced := fence == "fenced" || fence == "filtered_fenced"
	tx := m.client.NewTransaction()
	s, err := m.state(ctx, tx)
	if err != nil {
		return TenantMigrationProgress{}, err
	}
	if s.Sealed {
		return s, errors.New("migration already sealed")
	}
	if start > s.Next || (!fenced && end > s.Next) {
		return TenantMigrationProgress{}, errors.New("range has not been copied")
	}
	// The read-only owner rejects even a predicate-only participant
	// in a public write transaction. In this mode the published policy
	// freezes the source. Keep destination and checkpoint predicates in
	// the commit and verify the freeze on both sides of the reads.
	observations := tx
	if fenced {
		observations = nil
	}
	next := BatchRequest{Inserts: map[string]any{}, SyncLevel: SyncLevelWrite}
	for offset, row := range m.rows[start:end] {
		source, err := m.read(ctx, observations, m.spec.Source, row.key)
		if err != nil {
			return TenantMigrationProgress{}, err
		}
		if source == nil && fence == "filtered_fenced" {
			return s, errors.New("filtered source cannot prove a missing migration image")
		}
		target, err := m.read(ctx, tx, m.spec.Target, row.dest)
		if err != nil {
			return TenantMigrationProgress{}, err
		}
		if start+offset >= s.Next && target != nil {
			return s, errors.New("uncopied migration key already exists at destination")
		}
		if source == nil {
			if target != nil {
				next.Deletes = append(next.Deletes, row.dest)
			}
			continue
		}
		_, image, err := m.images(row, source)
		if err != nil {
			return TenantMigrationProgress{}, err
		}
		if !sameMigrationImage(target, image) {
			next.Inserts[row.dest] = image
		}
	}
	writes := map[string]BatchRequest{}
	if len(next.Inserts)+len(next.Deletes) > 0 {
		writes[m.spec.Target] = next
	}
	if fenced {
		status, err := m.SourceFence(ctx)
		if err != nil {
			return s, err
		}
		if status != fence {
			return s, errors.New("source fence changed during reconciliation")
		}
	}
	s.Next = max(s.Next, end)
	s.Sealed = seal
	return m.commit(ctx, tx, s, writes)
}
