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

// ContentMergeSyncLevel confirms durable application. Search visibility is
// verified separately before a publication can advance.
const ContentMergeSyncLevel = "write"

// PendingForField identifies the previous publication that must exclude a
// changed row until the inventory has been verified and published.
const PendingForField = "source_pending_for"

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
	Status      string            `json:"status"`
	Upserted    int               `json:"upserted"`
	Deleted     int               `json:"deleted"`
	Skipped     int               `json:"skipped"`
	KeysScanned int               `json:"keys_scanned"`
	NextCursor  string            `json:"next_cursor"`
	KeyRange    KeyRange          `json:"key_range"`
	Failed      []json.RawMessage `json:"failed"`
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
	inventory                       map[string]bool
	verified                        map[string][32]byte
	publicationProofs               map[string]string
	pending                         map[string][32]byte
	options                         *WriteOptions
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
	w := &SyncWriter{client: client, table: table, sourceID: sourceID, namespace: namespace, bounds: recordRange(sourceID), inventory: map[string]bool{}, verified: map[string][32]byte{}, authoritative: authoritative}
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

// Upsert is the synchronous form of Write. On return every submitted
// document has the expected query-visible projection.
func (w *SyncWriter) Upsert(ctx context.Context, documents map[string]Document) (MergeResult, error) {
	result, err := w.Write(ctx, documents, WriteOptions{})
	if err != nil {
		return result, err
	}
	if err := w.Verify(ctx); err != nil {
		w.failed = true
		return result, err
	}
	return result, nil
}

type WriteOptions struct {
	// PendingFor is the currently published run, when the caller enforces
	// PendingForField on every read of that publication. The tag lives on
	// the outer row, outside provider metadata and the normalized digest.
	PendingFor string
}

// Write upserts a non-destructive page into an exclusive source range.
// It returns after durable acknowledgment. A checkpoint records the expected
// projections and must be revalidated on resume. Verify or Finish checks them
// in bounded batches before the caller publishes the inventory.
func (w *SyncWriter) Write(ctx context.Context, documents map[string]Document, options WriteOptions) (MergeResult, error) {
	if w.finished || w.failed || len(documents) == 0 || len(documents) > 1000 ||
		options.PendingFor != "" && !canonicalID(options.PendingFor) || w.options != nil && *w.options != options {
		w.failed = true
		return MergeResult{}, fmt.Errorf("invalid source merge page")
	}
	w.options = &options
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
		if doc.URI == "" || doc.Path == "" || doc.Revision == "" {
			w.failed = true
			return MergeResult{}, fmt.Errorf("invalid canonical source readiness record")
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
		delete(w.pending, id)
		delete(w.publicationProofs, id)
	}
	unchanged := map[string]string{}
	for page := (idReadPages{ids: ids, limit: 64}); len(page.ids) > 0; {
		_, hits, err := page.next(ctx, w.client.Query, w.table, publicationFields())
		if err != nil {
			return MergeResult{}, fmt.Errorf("source merge preflight: %w", err)
		}
		for _, hit := range hits {
			doc := documents[hit.ID]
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
				unchanged[hit.ID] = hit.Source.PendingFor
			}
		}
	}
	var err error
	rows := make(map[string]any, len(documents)-len(unchanged))
	changedIDs := []string{}
	for _, id := range ids {
		if _, ok := unchanged[id]; ok {
			continue
		}
		doc := documents[id]
		changedIDs = append(changedIDs, id)
		row, err := SourceRow(id, w.sourceID, w.namespace, doc)
		if err != nil {
			return MergeResult{}, err
		}
		if options.PendingFor != "" {
			row[PendingForField] = options.PendingFor
		}
		rows[id] = row
	}
	result := MergeResult{Status: "success", Skipped: len(unchanged)}
	if len(changedIDs) > 0 {
		// Deletes are disabled: excluding unchanged rows cannot remove gap records.
		cursor := changedIDs[0][:len(changedIDs[0])-1]
		result, err = w.merge(ctx, ScopedMergePage{KeyRange: w.bounds, Records: rows, LastMergedID: cursor, SyncLevel: ContentMergeSyncLevel}, changedIDs[len(changedIDs)-1], len(changedIDs))
		if err != nil {
			return result, err
		}
		if result.Deleted != 0 {
			w.failed = true
			return result, fmt.Errorf("non-destructive source merge reported deletions")
		}
		result.Skipped += len(unchanged)
	}
	for id, doc := range documents {
		pendingFor, matched := unchanged[id]
		if !matched {
			pendingFor = options.PendingFor
		}
		digest, err := rowProjectionDigest(doc, pendingFor)
		if err != nil {
			w.failed = true
			return MergeResult{}, err
		}
		if w.publicationProofs != nil {
			w.publicationProofs[id] = hex.EncodeToString(digest[:])
		}
		if matched {
			w.verified[id] = digest
		} else {
			if w.pending == nil {
				w.pending = make(map[string][32]byte)
			}
			w.pending[id] = digest
		}
	}
	return result, nil
}

// Verify waits only for outstanding projections, keeping hashes instead of
// retaining file contents between pages. A failed read leaves them pending.
// Retrying verification never repeats a write.
func (w *SyncWriter) Verify(ctx context.Context) error {
	if w.finished || w.failed {
		return fmt.Errorf("source sync writer is finished or failed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(w.pending) == 0 {
		return nil
	}
	keys := make([]string, 0, len(w.pending))
	for id := range w.pending {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	// Use the same bounded visibility window as WaitForDocuments per
	// batch. The caller's deadline always caps the complete inventory.
	for len(keys) > 0 {
		batch := keys[:min(1000, len(keys))]
		if err := waitForProjections(ctx, w.client.Query, w.table, batch, w.pending, w.sourceID); err != nil {
			return fmt.Errorf("source merge visibility: %w", err)
		}
		for _, id := range batch {
			w.verified[id] = w.pending[id]
			delete(w.pending, id)
		}
		keys = keys[len(batch):]
	}
	return nil
}

// TrackPublicationProofs records the expected digest of each acknowledged
// document. Store the map with its pinned manifest. It does not by itself
// establish query visibility, authority, or completion.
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
	for id, proof := range proofs {
		if _, ok := w.pending[id]; ok || !w.inventory[id] {
			continue
		}
		var digest [32]byte
		if len(proof) == hex.EncodedLen(len(digest)) {
			if _, err := hex.Decode(digest[:], []byte(proof)); err == nil {
				w.verified[id] = digest
			}
		}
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
		_, hits, err := page.nextExpected(ctx, w.client.Query, w.table, fields)
		if err != nil {
			return nil, fmt.Errorf("source checkpoint verification: %w", err)
		}
		for _, hit := range hits {
			doc := hit.Source.Document
			if !sourceRowMatches(hit, w.sourceID) || validateSourceIdentity(hit.ID, w.sourceID, w.namespace, doc) != nil {
				continue
			}
			digest, err := rowProjectionDigest(doc, hit.Source.PendingFor)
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

// Finish reconciles only a complete, verified inventory. The scoped primary
// scan validates every retained ID before any deletion. A prefix count cannot
// prove membership. It only selects whether to ask for a read-only scan first.
func (w *SyncWriter) Finish(ctx context.Context) (MergeResult, error) {
	if err := w.Verify(ctx); err != nil {
		return MergeResult{}, err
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
	count, err := w.rangeCount(ctx)
	if err != nil {
		return MergeResult{}, err
	}
	page := ScopedMergePage{KeyRange: w.bounds, Records: map[string]any{}, RetainIDs: ids, LastMergedID: w.bounds.From, SyncLevel: ContentMergeSyncLevel}
	var result MergeResult
	if count < len(ids) {
		// A bulk view can lag the last point lookup. Never authorize
		// reconciliation until the retained inventory is accounted for.
		if err := waitForProjectionPoll(ctx); err != nil {
			return MergeResult{}, err
		}
		count, err = w.rangeCount(ctx)
		if err != nil {
			return MergeResult{}, err
		}
		if count < len(ids) {
			return MergeResult{}, fmt.Errorf("verified source records are no longer query-visible; refusing completion")
		}
	}
	if count == len(ids) {
		// A previous cleanup may have committed before losing its reply.
		// With deletion disabled the server checks keys without changing any.
		result, err = w.merge(ctx, page, w.bounds.To, len(ids))
		if err != nil {
			return result, err
		}
	}
	if count != len(ids) || result.KeysScanned > len(ids) {
		page.DeleteMissing = true
		result, err = w.merge(ctx, page, w.bounds.To, len(ids))
		if err != nil {
			return result, err
		}
		if err = w.waitForRangeCount(ctx, len(ids)); err != nil {
			w.failed = true
			return result, err
		}
	}
	// Equal counts can hide a different key, or an interrupted writer may
	// have changed the same key. Check the actual retained projections.
	if err = w.verifyRetainedRows(ctx, ids); err != nil {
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

	if err := ctx.Err(); err != nil {
		return MergeResult{}, err
	}
	raw, err := w.client.Merge(ctx, w.table, body)
	if err != nil {
		return MergeResult{}, err
	}
	// Missing or null counters must not decode as an acknowledged zero.
	result.Upserted, result.Skipped, result.Deleted, result.KeysScanned = -1, -1, -1, -1
	ack := struct {
		*MergeResult
		DeletedIDs json.RawMessage `json:"deleted_ids"`
		Message    json.RawMessage `json:"message"`
	}{MergeResult: &result}
	if err := decodeSyncJSON(raw, &ack); err != nil {
		return result, err
	}
	cursor := expectedTo
	if len(page.Records) == 0 {
		cursor = page.LastMergedID
	}
	if result.Status != "success" || result.Failed == nil || len(result.Failed) != 0 ||
		len(ack.DeletedIDs) > 0 || len(ack.Message) > 0 ||
		result.Upserted < 0 || result.Skipped < 0 || result.Deleted < 0 ||
		result.Skipped != count-result.Upserted || result.KeysScanned < result.Skipped ||
		result.NextCursor != cursor || result.KeyRange.From != page.LastMergedID || result.KeyRange.To != expectedTo ||
		!page.DeleteMissing && result.Deleted != 0 ||
		len(page.Records) == 0 && result.Upserted != 0 ||
		page.DeleteMissing && result.Deleted != result.KeysScanned-result.Skipped {
		return result, fmt.Errorf("runtime did not acknowledge a complete bounded source merge")
	}
	return result, nil
}

// idReadPages is only for independent positive identity checks. A negative
// cleanup predicate, a ranked page or a mutation cannot be partitioned this way.
// An ID set already bounds the result, so ordinary batches do not request
// sorted pagination. Sorting would retain a whole table just to read a few
// keys. Only replay a snapshot supplied by the server during this pass.
type idReadPages struct {
	ids   []string
	limit int
	view  *queryFreshness // nil until the first successful batch
}

func (p *idReadPages) next(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, fields []string) ([]string, []syncHit, error) {
	for len(p.ids) > 0 && p.limit > 0 {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		keys := p.ids[:min(p.limit, len(p.ids))]
		request := map[string]any{"query": documentIDsQuery(keys), "fields": fields, "limit": len(keys)}
		if p.view != nil && p.view.Snapshot != "" {
			request["order_by"] = []any{map[string]any{"field": "_id", "desc": false}}
			request["remote_snapshot"] = p.view.Snapshot
		}
		body, err := json.Marshal(request)
		if err != nil {
			return nil, nil, err
		}
		r, view, err := readSyncEvidence(ctx, query, table, body)
		if err != nil {
			var response interface{ AntflyResponseBudgetExceeded() bool }
			tooLarge := errors.As(err, &response) && response.AntflyResponseBudgetExceeded() || candidateBudgetExceeded(err)
			if len(keys) > 1 && tooLarge {
				p.limit = len(keys) / 2
				continue
			}
			return nil, nil, err
		}
		hits, _, err := r.readHits(view, positiveIDRead)
		if err != nil {
			return nil, nil, err
		}
		if p.view != nil && *p.view != view {
			return nil, nil, fmt.Errorf("source identity read changed views during verification")
		}

		allowed := make(map[string]struct{}, len(keys))
		for _, id := range keys {
			allowed[id] = struct{}{}
		}
		for _, hit := range hits {
			if _, ok := allowed[hit.ID]; !ok {
				return nil, nil, fmt.Errorf("unexpected canonical readiness identity outside requested page or duplicate")
			}
			delete(allowed, hit.ID)
		}
		p.view = &view
		p.ids = p.ids[len(keys):]
		return keys, hits, nil
	}
	return nil, nil, fmt.Errorf("empty source identity page")
}

// A point read can see a committed replacement before a multi-ID index
// scan sees it. For an existing receipt, give only omitted keys one more
// independent lookup. A normal preflight expects misses, and a retained
// view cannot be advanced. Neither path uses this recovery read.
func (p *idReadPages) nextExpected(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, fields []string) ([]string, []syncHit, error) {
	keys, hits, err := p.next(ctx, query, table, fields)
	if err != nil || len(hits) == len(keys) || p.view.Snapshot != "" {
		return keys, hits, err
	}
	seen := make(map[string]bool, len(hits))
	for _, hit := range hits {
		seen[hit.ID] = true
	}
	missing := make([]string, 0, len(keys)-len(hits))
	for _, key := range keys {
		if !seen[key] {
			missing = append(missing, key)
		}
	}
	if err := waitForProjectionPoll(ctx); err != nil {
		return nil, nil, err
	}
	for retry := (idReadPages{ids: missing, limit: p.limit, view: p.view}); len(retry.ids) > 0; {
		_, more, err := retry.next(ctx, query, table, fields)
		if err != nil {
			return nil, nil, err
		}
		hits = append(hits, more...)
	}
	return keys, hits, nil
}

func waitForProjectionPoll(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(100 * time.Millisecond):
		return nil
	}
}

func candidateBudgetExceeded(err error) bool {
	var candidate interface{ AntflyCandidateBudgetExceeded() bool }
	return errors.As(err, &candidate) && candidate.AntflyCandidateBudgetExceeded()
}

type syncHit struct {
	ID     string `json:"_id"`
	Source struct {
		ID         string   `json:"id"`
		SourceID   string   `json:"source_id"`
		DocType    string   `json:"doc_type"`
		PendingFor string   `json:"source_pending_for"`
		Document   Document `json:"-"`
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

// Ordered pages require an explicit live-read marker or a retained snapshot.
func decodeSyncPage(raw []byte) ([]syncHit, queryFreshness, error) {
	r, view, err := decodeSyncResult(raw)
	if err != nil {
		return nil, view, err
	}
	return r.readHits(view, orderedRead)
}

type syncReadKind uint8

const (
	orderedRead syncReadKind = iota
	positiveIDRead
)

type syncQueryResult struct {
	Proof     json.RawMessage `json:"consistency"`
	Freshness json.RawMessage `json:"freshness"`
	Shards    json.RawMessage `json:"shard_reads"`
	Status    int             `json:"status"`
	Error     json.RawMessage `json:"error"`
	Partial   bool            `json:"partial"`
	TimedOut  bool            `json:"timed_out"`
	Snapshot  json.RawMessage `json:"remote_snapshot"`
	LiveRead  json.RawMessage `json:"live_read"`
	Hits      struct {
		Total *struct {
			Value    *int   `json:"value"`
			Relation string `json:"relation"`
		} `json:"total"`
		Hits []syncHit `json:"hits"`
	} `json:"hits"`
}

func (r *syncQueryResult) exactTotal() (int, bool) {
	total := r.Hits.Total
	if total == nil || total.Value == nil || *total.Value < 0 || (total.Relation != "exact" && total.Relation != "eq") {
		return 0, false
	}
	return *total.Value, true
}

func decodeSyncResult(raw []byte) (*syncQueryResult, queryFreshness, error) {
	var result struct {
		Status    *int              `json:"status"`
		Error     json.RawMessage   `json:"error"`
		Partial   bool              `json:"partial"`
		TimedOut  bool              `json:"timed_out"`
		Responses []syncQueryResult `json:"responses"`
	}
	var view queryFreshness
	if err := decodeSyncJSON(raw, &result); err != nil {
		return nil, view, err
	}
	if result.Partial || result.TimedOut || len(result.Responses) != 1 ||
		result.Status != nil && *result.Status != 200 || len(result.Error) > 0 && string(result.Error) != "null" {
		return nil, view, fmt.Errorf("source sync requires one complete query result")
	}
	r := &result.Responses[0]
	if r.Status != 200 || r.Partial || r.TimedOut || len(r.Error) > 0 && string(r.Error) != "null" || r.Hits.Hits == nil {
		return nil, view, fmt.Errorf("source sync requires a successful query")
	}
	if len(r.Snapshot) > 0 || len(r.LiveRead) > 0 {
		if len(r.Snapshot) > 0 && (json.Unmarshal(r.Snapshot, &view.Snapshot) != nil || view.Snapshot == "") ||
			len(r.LiveRead) > 0 && (json.Unmarshal(r.LiveRead, &view.LiveRead) != nil || !view.LiveRead) || !view.readable() {
			return nil, queryFreshness{}, fmt.Errorf("invalid source query read marker")
		}
	}
	return r, view, nil
}

// A published index can legitimately be behind the primary. A hit from
// that view is useful for search, but cannot establish that a previous,
// interrupted merge left the same row in storage. For source verification
// only, wait for the target observed on the first read of this exact request.
// Later unrelated writes must not move that target. Older primary-only ID
// reads have no index observation and still require a complete response.
func readSyncEvidence(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, body []byte) (*syncQueryResult, queryFreshness, error) {
	var floor map[uint64]uint64
	var empty queryFreshness
	for {
		if err := ctx.Err(); err != nil {
			return nil, empty, err
		}
		raw, err := query(ctx, table, body)
		if err != nil {
			return nil, empty, err
		}
		if err := ctx.Err(); err != nil {
			return nil, empty, err
		}
		if len(raw) > maxPublisherResponseBytes {
			return nil, empty, &ResponseBudgetError{LimitBytes: maxPublisherResponseBytes}
		}
		r, view, err := decodeSyncResult(raw)
		if err != nil {
			return nil, empty, err
		}
		next, err := r.pendingEvidence(floor)
		if err != nil {
			return nil, empty, err
		}
		if next == nil {
			return r, view, nil
		}
		if view.Snapshot != "" {
			return nil, empty, fmt.Errorf("retained source evidence predates the required projection")
		}
		if floor == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			floor = next
		}
		if err := waitForProjectionPoll(ctx); err != nil {
			return nil, empty, fmt.Errorf("source verification is behind the observed target: %w", err)
		}
	}
}

func (r *syncQueryResult) pendingEvidence(floor map[uint64]uint64) (map[uint64]uint64, error) {
	invalid := errors.New("missing or incompatible source verification evidence")
	var reads []publishedObservation
	switch {
	case r.Shards != nil:
		if r.Proof != nil || r.Freshness != nil || json.Unmarshal(r.Shards, &reads) != nil || len(reads) == 0 {
			return nil, invalid
		}
	case r.Proof != nil || r.Freshness != nil:
		var single publishedObservation
		if json.Unmarshal(r.Proof, &single.Proof) != nil || json.Unmarshal(r.Freshness, &single.Freshness) != nil {
			return nil, invalid
		}
		reads = []publishedObservation{single}
	case floor == nil:
		return nil, nil
	}
	if floor != nil && len(reads) != len(floor) {
		return nil, invalid
	}
	targets := make(map[uint64]uint64, len(reads))
	pending := false
	for _, o := range reads {
		if _, seen := targets[o.GroupID]; seen || r.Shards != nil && o.GroupID == 0 || !o.validRevisions() {
			return nil, invalid
		}
		target := *o.Freshness.Target
		if floor != nil {
			var ok bool
			if target, ok = floor[o.GroupID]; !ok {
				return nil, invalid
			}
		}
		targets[o.GroupID] = target
		pending = pending || *o.Proof.Read < target
	}
	if !pending {
		return nil, nil
	}
	return targets, nil
}

func (r *syncQueryResult) readHits(view queryFreshness, kind syncReadKind) ([]syncHit, queryFreshness, error) {
	if kind == orderedRead && !view.readable() {
		return nil, view, fmt.Errorf("source sync requires an explicit read source")
	}
	n := len(r.Hits.Hits)
	if !view.readable() || r.Hits.Total != nil {
		total, exact := r.exactTotal()
		// Sorted cursors can return a single page of a larger query.
		t := r.Hits.Total
		paged := kind == orderedRead && n > 0 && t != nil && t.Value != nil && *t.Value >= n && (exact || t.Relation == "gte")
		if !paged && (!exact || total != n) {
			return nil, view, fmt.Errorf("incomplete source lookup results")
		}
	}
	return r.Hits.Hits, view, nil
}

func (w *SyncWriter) verifyRetainedRows(ctx context.Context, ids []string) error {
	for page := (idReadPages{ids: ids, limit: 1000}); len(page.ids) > 0; {
		keys, hits, err := page.nextExpected(ctx, w.client.Query, w.table, sourceRowFields())
		if err != nil {
			return fmt.Errorf("source retained ID verification: %w", err)
		}
		if len(hits) != len(keys) {
			return fmt.Errorf("verified source records are no longer query-visible; refusing completion")
		}
		for _, hit := range hits {
			got, err := rowProjectionDigest(hit.Source.Document, hit.Source.PendingFor)
			if err != nil {
				return err
			}
			if !sourceRowMatches(hit, w.sourceID) || got != w.verified[hit.ID] {
				return fmt.Errorf("verified source projection changed during reconciliation; refusing completion")
			}
		}
	}
	return ctx.Err()
}

// Count only this writer's exclusive prefix. Neither the query tree nor a
// retained cursor grows with the size of the inventory.
func (w *SyncWriter) rangeCount(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	body, _ := json.Marshal(map[string]any{"filter_prefix": w.bounds.From, "count": true, "query": map[string]any{"match_all": map[string]any{}}, "fields": []string{"_id"}, "limit": 1})
	r, _, err := readSyncEvidence(ctx, w.client.Query, w.table, body)
	if err != nil {
		return 0, fmt.Errorf("source cleanup range: %w", err)
	}
	n, ok := r.exactTotal()
	if !ok || len(r.Hits.Hits) != 0 {
		return 0, fmt.Errorf("source cleanup requires an exact prefix count")
	}
	return n, nil
}

func (w *SyncWriter) waitForRangeCount(ctx context.Context, expected int) error {
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		n, err := w.rangeCount(wait)
		if err != nil {
			return err
		}
		if n == expected {
			return nil
		}
		if err := waitForProjectionPoll(wait); err != nil {
			return fmt.Errorf("source reconciliation is not query-visible: %w", err)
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
