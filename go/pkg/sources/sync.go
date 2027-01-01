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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const ScopedMergeContentType = "application/vnd.antfly.scoped-merge.v1+json"

// RecordKey separates the provider's identity from the destination key. Every
// provider belonging to one logical source shares a single exclusive key range.
//
// This is the legacy, namespace-less formula: sha256(providerID), where
// providerID is the connector's own acquisition identity (item.ID), which
// embeds the connector's location (URL/bucket/path) and is unrelated to the
// bytes it names. A source with no identity.namespace set keeps this formula
// forever, byte for byte, so nothing persisted before namespaces existed is
// affected. See IdentityKey for the namespace-scoped formula.
func RecordKey(sourceID, providerID string) (string, error) {
	if !canonicalID(sourceID) || !ownedID(providerID, "job/"+sourceID) {
		return "", fmt.Errorf("invalid source record identity")
	}
	digest := sha256.Sum256([]byte(providerID))
	return RecordPrefix(sourceID) + hex.EncodeToString(digest[:]), nil
}

// IdentityKey computes a source row's key. With no namespace, it is exactly
// RecordKey(sourceID, providerID) -- including its validation -- so adopting
// this function changes nothing for a source that has not set
// identity.namespace. With a namespace, the key is
// sha256(namespace + "/" + relativeKey) instead: identity follows the row's
// position under the source's own root, not the provider's acquisition
// identity, so a connection or provider change that preserves the namespace
// and relative key keeps the same row instead of re-keying it.
//
// Setting namespace to a source's current provider-ID prefix (i.e.
// namespace = strings.TrimSuffix(providerID, "/"+relativeKey)) reconstructs
// providerID byte for byte when concatenated back with relativeKey, by
// construction; it does not by itself reproduce RecordKey's legacy digest,
// because the two formulas hash different strings (the full providerID vs.
// namespace+"/"+relativeKey) -- UNLESS the adopted namespace is exactly that
// prefix, in which case namespace+"/"+relativeKey IS providerID again, byte
// for byte, and the two formulas hash the identical string and so produce
// the identical key. See LegacyNamespace, which derives that exact prefix.
// A namespace adopted as anything else re-keys every row exactly once;
// only a brand new source (given an opaque namespace at creation before
// any row exists) never has rows to re-key in the first place.
// An empty relative key is valid for a bucket object whose name exactly equals
// its prefix. Publication requires explicit relative_key metadata for that case.
func IdentityKey(sourceID, namespace, relativeKey, providerID string) (string, error) {
	if namespace == "" {
		return RecordKey(sourceID, providerID)
	}
	if !canonicalID(sourceID) || !utf8.ValidString(relativeKey) || strings.ContainsRune(relativeKey, 0) || !utf8.ValidString(namespace) || strings.ContainsRune(namespace, 0) {
		return "", fmt.Errorf("invalid source record identity")
	}
	digest := sha256.Sum256([]byte(namespace + "/" + relativeKey))
	prefix := RecordPrefix(sourceID)
	if domain, shared := strings.CutPrefix(namespace, "knowledge/v1/"); shared {
		if len(domain) != 64 || strings.ToLower(domain) != domain {
			return "", fmt.Errorf("invalid shared domain key")
		}
		if _, err := hex.DecodeString(domain); err != nil {
			return "", fmt.Errorf("invalid shared domain key")
		}
		prefix += "k1/" + domain + "/"
	}
	return prefix + hex.EncodeToString(digest[:]), nil
}

// LegacyNamespace derives the one namespace that reproduces sourceID's
// current (pre-identity.namespace) row keys for every given item:
// strings.TrimSuffix(item.ID, "/"+relativeKey), where relativeKey is
// relativeKeyFor(sourceID, item). That value is determined entirely by the
// connection and config that produced these items (the provider scheme, the
// "job/<sourceID>" acquisition namespace, and any bucket/prefix), never by
// an individual item, so it must be identical across every item given here;
// a general, connector-independent way to find it, since it only has to
// read what each connector already put in item.ID and item.RelativeKey, not
// re-derive either from scratch.
//
// Adopting this exact namespace makes IdentityKey(sourceID, namespace,
// relativeKey, _) equal RecordKey(sourceID, providerID) for every one of
// these items (see IdentityKey), so a source that sets it keeps every
// existing row's key, even if its connection or config changes in the same
// request. Items that disagree on this prefix return an error rather than
// silently picking one, since adopting the wrong one re-keys every row that
// disagreed with it, and no items given at all is also an error -- the
// caller decides what an empty inventory means for its own purpose (for
// example, nothing to re-key at all).
func LegacyNamespace(sourceID string, items []Item) (string, error) {
	if len(items) == 0 {
		return "", fmt.Errorf("no items to derive a legacy namespace from")
	}
	namespace := ""
	for i, item := range items {
		relativeKey := relativeKeyFor(sourceID, item)
		suffix := "/" + relativeKey
		if !strings.HasSuffix(item.ID, suffix) {
			return "", fmt.Errorf("item %q does not end with its relative key %q; cannot derive a legacy namespace", item.ID, relativeKey)
		}
		candidate := strings.TrimSuffix(item.ID, suffix)
		switch {
		case i == 0:
			namespace = candidate
		case candidate != namespace:
			return "", fmt.Errorf("items disagree on their legacy namespace prefix (%q vs %q); refusing to adopt either", namespace, candidate)
		}
	}
	return namespace, nil
}
func RecordPrefix(sourceID string) string { return "source://job/" + sourceID + "/records/" }
func recordRange(sourceID string) KeyRange {
	prefix := RecordPrefix(sourceID)
	return KeyRange{From: prefix, To: strings.TrimSuffix(prefix, "/") + "0"}
}

type KeyRange struct {
	From string `json:"from"`
	To   string `json:"to"`
}
type ScopedMergePage struct {
	KeyRange      KeyRange       `json:"key_range"`
	Records       map[string]any `json:"records"`
	RetainIDs     []string       `json:"retain_ids,omitempty"`
	LastMergedID  string         `json:"last_merged_id,omitempty"`
	DeleteMissing bool           `json:"delete_missing"`
	SyncLevel     string         `json:"sync_level"`
}
type ScopedMergeRequest struct {
	ScopedMerge ScopedMergePage `json:"scoped_merge"`
}
type MergeResult struct {
	Status     string            `json:"status"`
	Upserted   int               `json:"upserted"`
	Deleted    int               `json:"deleted"`
	Skipped    int               `json:"skipped"`
	NextCursor string            `json:"next_cursor"`
	KeyRange   KeyRange          `json:"key_range"`
	Failed     []json.RawMessage `json:"failed"`
}

type SyncClient interface {
	Query(context.Context, string, []byte) ([]byte, error)
	Merge(context.Context, string, []byte) ([]byte, error)
	Batch(context.Context, string, map[string]any, []string) error
}

// SyncMergeValidator optionally enforces application policy against the exact
// serialized request before dispatch. Implementations must be read-only and
// must never dispatch writes. Rejection leaves that page unverified while
// allowing other pages to proceed. Any Merge error still fences the writer.
type SyncMergeValidator interface {
	ValidateMerge(context.Context, string, []byte) error
}

// SyncWriter performs non-destructive writes first. Finish reconciles missing
// records only after every item in a complete pinned inventory is query-visible.
// Runtimes must serialize writers for the same source; different source ranges
// may share a table. No fallback to legacy/unbounded LinearMerge is permitted.
type SyncWriter struct {
	client                          SyncClient
	table, sourceID, namespace      string
	bounds                          KeyRange
	inventory, verified             map[string]bool
	publicationProofs               map[string]string
	authoritative, finished, failed bool
}

// NewSyncWriter pins a namespace-less (legacy) inventory: every key is
// RecordKey(sourceID, id), byte for byte. Equivalent to
// NewSyncWriterWithIdentity with an empty namespace and items that carry no
// relative key, since IdentityKey only consults relativeKey when a namespace
// is set.
func NewSyncWriter(client SyncClient, table, sourceID string, providerIDs []string, authoritative bool) (*SyncWriter, error) {
	items := make([]Item, len(providerIDs))
	for i, id := range providerIDs {
		items[i] = Item{ID: id}
	}
	return NewSyncWriterWithIdentity(client, table, sourceID, "", items, authoritative)
}

// RecordKey returns the physical key a sync writer will use for this item.
// It resolves the same native relative key for namespaced and legacy sources.
func (item Item) RecordKey(sourceID, namespace string) (string, error) {
	return IdentityKey(sourceID, namespace, relativeKeyFor(sourceID, item), item.ID)
}

// NewSyncWriterWithIdentity pins an inventory keyed by IdentityKey(sourceID,
// namespace, item.RelativeKey (or its native-ID fallback), item.ID). With an
// empty namespace this is exactly NewSyncWriter.
func NewSyncWriterWithIdentity(client SyncClient, table, sourceID, namespace string, items []Item, authoritative bool) (*SyncWriter, error) {
	if client == nil || table == "" || !canonicalID(sourceID) || len(items) > maxCollaborationSourceObjects {
		return nil, fmt.Errorf("invalid source sync configuration")
	}
	w := &SyncWriter{client: client, table: table, sourceID: sourceID, namespace: namespace, bounds: recordRange(sourceID), inventory: map[string]bool{}, verified: map[string]bool{}, authoritative: authoritative}
	for _, item := range items {
		key, err := item.RecordKey(sourceID, namespace)
		if err != nil {
			return nil, err
		}
		if w.inventory[key] {
			return nil, fmt.Errorf("duplicate source inventory identity")
		}
		w.inventory[key] = true
	}
	return w, nil
}

// A stored SHA-256 field is a claim about the bytes. Check both in the
// same ID read before reusing a row or accepting a checkpoint.
func publicationFields() []string { return append(sourceRowFields(), "content.text") }

// Upsert verifies unchanged rows against a fresh complete normalized projection.
// Only changed rows are submitted to scoped LinearMerge.
// documents is updated with the exact projection verified by the shared barrier.
// Skipped includes fresh query proofs; read-only no-ops have no merge cursor/range.
// Invalid input closes the writer so earlier proofs cannot authorize cleanup.
func (w *SyncWriter) Upsert(ctx context.Context, documents map[string]Document) (MergeResult, error) {
	if w.finished || w.failed || len(documents) == 0 || len(documents) > 1000 {
		w.failed = true
		return MergeResult{}, fmt.Errorf("invalid source merge page")
	}
	ids := make([]string, 0, len(documents))
	for id, doc := range documents {
		if _, present := doc.Metadata["relative_key"].(string); w.namespace != "" && !present {
			w.failed = true
			return MergeResult{}, fmt.Errorf("record is missing its relative key")
		}
		key, err := IdentityKey(w.sourceID, w.namespace, configString(doc.Metadata, "relative_key"), configString(doc.Metadata, "identity"))
		if err != nil || key != id || !w.inventory[id] || configString(doc.Metadata, "source_id") != w.sourceID {
			w.failed = true
			return MergeResult{}, fmt.Errorf("record outside pinned source inventory")
		}
		if err := validateDocumentContent(doc); err != nil {
			w.failed = true
			return MergeResult{}, err
		}

		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		delete(w.verified, id)
	}
	seen := map[string]bool{}
	unchanged := map[string]bool{}
	for page := (idReadPages{ids: ids, limit: 64}); len(page.ids) > 0; {
		_, hits, err := page.next(ctx, w.client.Query, w.table, publicationFields())
		if err != nil {
			return MergeResult{}, fmt.Errorf("source merge preflight: %w", err)
		}
		for _, hit := range hits {
			doc, ok := documents[hit.ID]
			if !ok || seen[hit.ID] {
				return MergeResult{}, fmt.Errorf("unexpected source metadata identity")
			}
			seen[hit.ID] = true
			before, after := hit.Source.Document, doc
			before.IndexedAt, after.IndexedAt = 0, 0
			a, err := projectionDigest(before)
			if err != nil {
				return MergeResult{}, err
			}
			b, err := projectionDigest(after)
			if err != nil {
				return MergeResult{}, err
			}
			if a == b && before.Content == after.Content && sourceRowMatches(hit, w.sourceID) {
				doc.IndexedAt = hit.Source.Document.IndexedAt
				documents[hit.ID] = doc
				unchanged[hit.ID] = true
			}
		}
	}
	var err error
	rows := make(map[string]any, len(documents)-len(unchanged))
	changed := map[string]Document{}
	changedIDs := []string{}
	for _, id := range ids {
		if unchanged[id] {
			continue
		}
		doc := documents[id]
		changed[id] = doc
		changedIDs = append(changedIDs, id)
		rows[id], err = SourceRow(id, w.sourceID, w.namespace, doc)
		if err != nil {
			return MergeResult{}, err
		}
	}
	result := MergeResult{Status: "success", Skipped: len(unchanged)}
	if len(changedIDs) > 0 {
		// Deletes are disabled: excluding unchanged rows cannot remove gap records.
		cursor := changedIDs[0][:len(changedIDs[0])-1]
		result, err = w.merge(ctx, ScopedMergePage{KeyRange: w.bounds, Records: rows, LastMergedID: cursor, SyncLevel: "write"}, changedIDs[len(changedIDs)-1], len(changedIDs))
		if err != nil {
			return result, err
		}
		if result.Deleted != 0 {
			w.failed = true
			return result, fmt.Errorf("non-destructive source merge reported deletions")
		}
		if err := waitForDocuments(ctx, w.client.Query, w.table, changed, true); err != nil {
			w.failed = true
			return result, fmt.Errorf("source merge visibility: %w", err)
		}
		result.Skipped += len(unchanged)
	}
	for id, doc := range documents {
		if w.publicationProofs != nil {
			digest, err := projectionDigest(doc)
			if err != nil {
				w.failed = true
				return MergeResult{}, err
			}
			w.publicationProofs[id] = hex.EncodeToString(digest[:])
		}
		w.verified[id] = true
	}
	return result, nil
}

// TrackPublicationProofs enables durable checkpoints for this writer. The
// caller stores the proof map together with its pinned acquisition manifest.
func (w *SyncWriter) TrackPublicationProofs() {
	w.publicationProofs = make(map[string]string, len(w.inventory))
}

func (w *SyncWriter) PublicationProofs() map[string]string {
	return w.publicationProofs
}

// RestorePublicationProofs rechecks the supplied inventory subset in bounded
// batches. A mismatch leaves the writer unmodified.
func (w *SyncWriter) RestorePublicationProofs(ctx context.Context, proofs map[string]string) (bool, error) {
	return w.restorePublicationProofs(ctx, proofs, false)
}

// RestoreAdditivePublicationProofs rechecks native receipts for an additive
// writer's owned subset. It never grants inventory completeness or deletion
// authority. Tracked receipts remain available for the next bounded checkpoint.
func (w *SyncWriter) RestoreAdditivePublicationProofs(ctx context.Context, proofs map[string]string) (bool, error) {
	if w.authoritative {
		return false, ErrInvalidInput
	}
	return w.restorePublicationProofs(ctx, proofs, true)
}

func (w *SyncWriter) restorePublicationProofs(ctx context.Context, proofs map[string]string, additive bool) (bool, error) {
	mode := matchProofs
	if additive {
		mode = matchAdditiveProofs
	}
	matched, err := w.readPublication(ctx, proofs, mode)
	if err != nil || len(matched) == 0 || len(matched) != len(proofs) {
		return false, err
	}
	w.markPublicationVerified(matched)
	if additive && w.publicationProofs != nil {
		for id, digest := range matched {
			w.publicationProofs[id] = digest
		}
	}
	return true, nil
}

func (w *SyncWriter) markPublicationVerified(proofs map[string]string) {
	for id := range proofs {
		w.verified[id] = true
	}
}

func (w *SyncWriter) matchPublicationProofs(ctx context.Context, proofs map[string]string) (map[string]string, error) {
	return w.readPublication(ctx, proofs, matchProofs)
}

// ReadPublicationText reads at most 64 previously published text records by
// physical key. The caller must bind proofs to the original pinned manifest
// and recheck provider access. Missing or changed rows are omitted. Reading
// never verifies the current inventory or grants authority to delete rows.
func (w *SyncWriter) ReadPublicationText(ctx context.Context, proofs map[string]string) (map[string]string, error) {
	if !w.authoritative || w.failed || w.finished || len(proofs) > 64 {
		return nil, ErrInvalidInput
	}
	return w.readPublication(ctx, proofs, matchText)
}

type publicationRead uint8

const (
	matchProofs publicationRead = iota
	matchAdditiveProofs
	matchText
)

func (w *SyncWriter) readPublication(ctx context.Context, proofs map[string]string, mode publicationRead) (map[string]string, error) {
	if (!w.authoritative && mode != matchAdditiveProofs) || w.failed || w.finished || len(proofs) == 0 || len(proofs) > len(w.inventory) {
		return nil, nil
	}
	ids := make([]string, 0, len(proofs))
	for id, digest := range proofs {
		if !w.inventory[id] || len(digest) != 64 {
			return nil, nil
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	fields := publicationFields()
	remaining := maxPublisherResponseBytes
	matched := make(map[string]string, len(proofs))
	for page := (idReadPages{ids: ids, limit: 64}); len(page.ids) > 0; {
		_, hits, err := page.next(ctx, w.client.Query, w.table, fields)
		if err != nil {
			return nil, fmt.Errorf("source checkpoint verification: %w", err)
		}
		seen := make(map[string]bool, len(hits))
		for _, hit := range hits {
			if seen[hit.ID] {
				return nil, fmt.Errorf("duplicate source publication proof identity")
			}
			seen[hit.ID] = true
			doc := hit.Source.Document
			if !sourceRowMatches(hit, w.sourceID) || validateSourceIdentity(hit.ID, w.sourceID, w.namespace, doc) != nil {
				continue
			}
			digest, err := projectionDigest(doc)
			if err != nil {
				return nil, err
			}
			expected := proofs[hit.ID]
			if hex.EncodeToString(digest[:]) != expected || validateDocumentContent(doc) != nil {
				continue
			}
			if mode != matchText {
				matched[hit.ID] = expected
				continue
			}
			if doc.Kind != "text" {
				continue
			}
			if len(doc.Content) > remaining {
				return nil, &ResponseBudgetError{LimitBytes: maxPublisherResponseBytes}
			}
			remaining -= len(doc.Content)
			matched[hit.ID] = doc.Content
		}
	}
	return matched, nil
}

// Finish never removes missing rows for partial inventories or repairs. A full
// run retains only already verified IDs, avoiding a second upload of all text.
func (w *SyncWriter) Finish(ctx context.Context) (MergeResult, error) {
	if w.finished || w.failed {
		return MergeResult{}, fmt.Errorf("source sync writer is finished or failed; resume the durable source run")
	}
	if !w.authoritative {
		return MergeResult{}, nil
	}
	if len(w.verified) != len(w.inventory) {
		return MergeResult{}, fmt.Errorf("source inventory is not completely verified; refusing reconciliation")
	}
	ids := make([]string, 0, len(w.inventory))
	for id := range w.inventory {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	// A fresh absence proof avoids replaying an already committed cleanup when
	// a prior run lost its acknowledgement. Retained snapshots let no-op syncs
	// avoid a merge; live reads require primary-store reconciliation below.
	clean, view, err := w.rangeIsClean(ctx, ids)
	if err != nil {
		return MergeResult{}, err
	}
	if clean && view.Snapshot != "" {
		// The absence proof and the existence checks must describe the same range.
		if err := w.verifyRetainedIDs(ctx, ids, view); err != nil {
			return MergeResult{}, err
		}
		w.finished = true
		return MergeResult{Status: "success", Skipped: len(ids)}, nil
	}
	// A lagging live index cannot prove absence. Reconcile against
	// primary storage even when its query is empty, and wait for index visibility
	// before using a subsequent live read to confirm the cleanup.
	page := ScopedMergePage{KeyRange: w.bounds, Records: map[string]any{}, RetainIDs: ids, LastMergedID: w.bounds.From, DeleteMissing: true, SyncLevel: "full_index"}
	result, err := w.merge(ctx, page, w.bounds.To, len(ids))
	if err != nil {
		return result, err
	}
	if result.Upserted != 0 || result.Skipped != len(ids) {
		w.failed = true
		return result, fmt.Errorf("source reconciliation did not retain every verified record")
	}
	if err := w.waitForCleanRange(ctx, ids); err != nil {
		w.failed = true
		return result, err
	}
	w.finished = true
	return result, nil
}
func (w *SyncWriter) merge(ctx context.Context, page ScopedMergePage, expectedTo string, count int) (result MergeResult, err error) {
	body, err := json.Marshal(ScopedMergeRequest{ScopedMerge: page})
	if err != nil {
		return MergeResult{}, err
	}
	if len(body) > 64<<20 {
		return MergeResult{}, fmt.Errorf("source merge page exceeds 64 MiB")
	}
	// A caller-owned policy may reject an exact serialized request before any
	// mutation is dispatched. Failed items remain unverified and cannot authorize
	// reconciliation, but independent siblings can still be written safely.
	if validator, ok := w.client.(SyncMergeValidator); ok {
		if err := validator.ValidateMerge(ctx, w.table, body); err != nil {
			return MergeResult{}, err
		}
	}
	// A lost/invalid acknowledgement cannot authorize another mutation or cleanup
	// on this writer. Recover with a new inventory writer and fresh visibility.
	defer func() {
		if err != nil {
			w.failed = true
		}
	}()

	raw, err := w.client.Merge(ctx, w.table, body)
	if err != nil {
		return MergeResult{}, err
	}
	if err := decodeSyncJSON(raw, &result); err != nil {
		return result, err
	}
	cursor := expectedTo
	if len(page.Records) == 0 {
		cursor = page.LastMergedID
	}
	if result.Status != "success" || len(result.Failed) != 0 || result.Upserted < 0 || result.Skipped < 0 || result.Deleted < 0 || result.Upserted+result.Skipped != count || result.NextCursor != cursor || result.KeyRange.From != page.LastMergedID || result.KeyRange.To != expectedTo {
		return result, fmt.Errorf("runtime did not acknowledge a complete bounded source merge")
	}
	return result, nil
}

// idReadPages is only for independent positive identity checks. A negative
// cleanup predicate, a ranked page or a mutation cannot be partitioned this way.
// One pass owns its read source. Sorted first pages on older servers can
// capture a durable table snapshot, even for a single ID. Reuse that view
// across independent ID batches, never across writes or visibility polls.
type idReadPages struct {
	ids   []string
	limit int
	view  queryFreshness
}

func (p *idReadPages) next(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, fields []string) ([]string, []syncHit, error) {
	for len(p.ids) > 0 && p.limit > 0 {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		keys := p.ids[:min(p.limit, len(p.ids))]
		request := map[string]any{"query": documentIDsQuery(keys), "fields": fields, "limit": len(keys), "order_by": []any{map[string]any{"field": "_id", "desc": false}}}
		if p.view.Snapshot != "" {
			request["remote_snapshot"] = p.view.Snapshot
		}
		body, err := json.Marshal(request)
		if err != nil {
			return nil, nil, err
		}
		raw, err := query(ctx, table, body)
		if err == nil && len(raw) > maxPublisherResponseBytes {
			err = &ResponseBudgetError{LimitBytes: maxPublisherResponseBytes}
		}
		if err != nil {
			var response interface{ AntflyResponseBudgetExceeded() bool }
			var candidate interface{ AntflyCandidateBudgetExceeded() bool }
			tooLarge := errors.As(err, &response) && response.AntflyResponseBudgetExceeded() ||
				errors.As(err, &candidate) && candidate.AntflyCandidateBudgetExceeded()
			if len(keys) > 1 && tooLarge {
				p.limit = len(keys) / 2
				continue
			}
			return nil, nil, err
		}
		hits, view, err := decodeSyncPage(raw)
		if err != nil {
			return nil, nil, err
		}
		if p.view.readable() && p.view != view {
			return nil, nil, fmt.Errorf("source identity read changed views during verification")
		}

		allowed := make(map[string]struct{}, len(keys))
		for _, id := range keys {
			allowed[id] = struct{}{}
		}
		for _, hit := range hits {
			if _, ok := allowed[hit.ID]; !ok {
				return nil, nil, fmt.Errorf("unexpected canonical readiness identity outside requested page")
			}
		}
		p.view = view
		p.ids = p.ids[len(keys):]
		return keys, hits, nil
	}
	return nil, nil, fmt.Errorf("empty source identity page")
}

type syncHit struct {
	ID     string `json:"_id"`
	Source struct {
		ID       string   `json:"id"`
		SourceID string   `json:"source_id"`
		DocType  string   `json:"doc_type"`
		Document Document `json:"-"`
	} `json:"_source"`
}

func decodeSyncJSON(raw []byte, target any) error {
	if len(raw) > 8<<20 {
		return fmt.Errorf("source sync response exceeds budget")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(target); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("invalid source sync response trailer")
	}
	return nil
}
func decodeSyncHits(raw []byte) ([]syncHit, error) {
	hits, _, err := decodeSyncPage(raw)
	return hits, err
}

func decodeSyncPage(raw []byte) ([]syncHit, queryFreshness, error) {
	var result struct {
		Responses []struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error"`
			queryFreshness
			Hits struct {
				Hits []syncHit `json:"hits"`
			} `json:"hits"`
		} `json:"responses"`
	}
	if err := decodeSyncJSON(raw, &result); err != nil {
		return nil, queryFreshness{}, err
	}
	if len(result.Responses) != 1 || result.Responses[0].Status != 200 || !result.Responses[0].readable() || len(result.Responses[0].Error) > 0 && string(result.Responses[0].Error) != "null" {
		return nil, queryFreshness{}, fmt.Errorf("source sync requires a successful query with an explicit read source")
	}
	return result.Responses[0].Hits.Hits, result.Responses[0].queryFreshness, nil
}

// A no-op cleanup still needs the retained-ID existence guard ordinarily
// supplied atomically by scoped merge. Recheck bounded batches before finishing.
func (w *SyncWriter) verifyRetainedIDs(ctx context.Context, ids []string, view queryFreshness) error {
	for page := (idReadPages{ids: ids, limit: 1000, view: view}); len(page.ids) > 0; {
		keys, hits, err := page.next(ctx, w.client.Query, w.table, []string{"_id"})
		if err != nil {
			return fmt.Errorf("source retained ID verification: %w", err)
		}
		expected := make(map[string]bool, len(keys))
		for _, id := range keys {
			expected[id] = true
		}
		for _, hit := range hits {
			if !expected[hit.ID] {
				return fmt.Errorf("unexpected retained source identity")
			}
			delete(expected, hit.ID)
		}
		if len(expected) > 0 {
			return fmt.Errorf("verified source records are no longer query-visible; refusing completion")
		}
	}
	return nil
}

func (w *SyncWriter) rangeIsClean(ctx context.Context, ids []string) (bool, queryFreshness, error) {
	query := map[string]any{"match_all": map[string]any{}}
	if len(ids) > 0 {
		query = map[string]any{"bool": map[string]any{"must_not": []any{documentIDsQuery(ids)}}}
	}
	body, _ := json.Marshal(map[string]any{"filter_prefix": RecordPrefix(w.sourceID), "query": query, "fields": []string{"_id"}, "limit": 1, "order_by": []any{map[string]any{"field": "_id", "desc": false}}})
	raw, err := w.client.Query(ctx, w.table, body)
	if err != nil {
		return false, queryFreshness{}, fmt.Errorf("source cleanup range: %w", err)
	}
	hits, freshness, err := decodeSyncPage(raw)
	if err != nil {
		return false, queryFreshness{}, err
	}
	for _, hit := range hits {
		if !strings.HasPrefix(hit.ID, RecordPrefix(w.sourceID)) {
			return false, queryFreshness{}, fmt.Errorf("source range query returned foreign identity")
		}
	}
	return len(hits) == 0, freshness, nil
}
func (w *SyncWriter) waitForCleanRange(ctx context.Context, ids []string) error {
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		clean, _, err := w.rangeIsClean(wait, ids)
		if err != nil {
			return err
		}
		if clean {
			return nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-wait.Done():
			timer.Stop()
			return fmt.Errorf("source reconciliation is not query-visible: %w", wait.Err())
		case <-timer.C:
		}
	}
}

// RetireLegacy removes only individually journaled provider IDs after the new
// bounded representation is complete. It cannot delete v2 or foreign rows.
func (w *SyncWriter) RetireLegacy(ctx context.Context, ids []string) error {
	if !w.finished || !w.authoritative {
		return fmt.Errorf("legacy retirement requires complete authoritative reconciliation")
	}
	for _, id := range ids {
		if !ownedID(id, "job/"+w.sourceID) || strings.HasPrefix(id, RecordPrefix(w.sourceID)) {
			return fmt.Errorf("invalid legacy source ownership")
		}
	}
	for start := 0; start < len(ids); start += 100 {
		batch := ids[start:min(start+100, len(ids))]
		if err := w.client.Batch(ctx, w.table, nil, batch); err != nil {
			return err
		}
		if err := WaitForAbsent(ctx, w.client.Query, w.table, batch); err != nil {
			return err
		}
	}
	return nil
}
