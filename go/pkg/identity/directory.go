package identity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/gofrs/flock"
)

const schema = "urn:ietf:params:scim:schemas:core:2.0:"
const message = "urn:ietf:params:scim:api:messages:2.0:"

type Member struct {
	Value string `json:"value"`
}
type Resource struct {
	Schemas  []string `json:"schemas"`
	ID       string   `json:"id"`
	External string   `json:"externalId,omitempty"`
	Name     string   `json:"userName,omitempty"`
	Display  string   `json:"displayName,omitempty"`
	Active   *bool    `json:"active,omitempty"`
	Members  []Member `json:"members,omitempty"`
	Region   string   `json:"region,omitempty"`
}

// Users and groups share a transport type, but storage backends must
// never acknowledge fields that the target resource cannot retain.
func (r Resource) validFields(kind ResourceKind) bool {
	switch kind {
	case Users:
		return len(r.Members) == 0
	case Groups:
		return r.Name == "" && r.Active == nil && r.Region == ""
	default:
		return false
	}
}

type records struct {
	Revision      uint64
	Realm         string
	Versions      map[string]uint64
	Users, Groups map[string]Resource
}

// Key order is independent of profile and membership updates. Build once
// on the first page, then invalidate only on a committed insert or delete.
// The directory write lock excludes in-flight readers during invalidation.
type resourceOrder struct {
	once sync.Once
	ids  []string
}

func (o *resourceOrder) sorted(entries map[string]Resource) []string {
	o.once.Do(func() {
		o.ids = make([]string, 0, len(entries))
		for id := range entries {
			o.ids = append(o.ids, id)
		}
		slices.Sort(o.ids)
	})
	return o.ids
}

type Directory struct {
	broken                bool
	mu                    sync.RWMutex
	userOrder, groupOrder resourceOrder
	file                  string
	lock                  *flock.Flock
	data                  records
	token                 [32]byte
	audit                 *slog.Logger
}

// OpenDirectory binds a directory to exactly one upstream provider. An
// externalId is the provider's immutable subject, never a display name.
func OpenDirectory(path, realm, token string) (*Directory, error) {
	if realm == "" || len(token) < 32 || path == "" {
		return nil, errors.New("invalid directory configuration")
	}
	d := &Directory{file: path, lock: flock.New(path + ".lock"), token: sha256.Sum256([]byte(token)), audit: slog.Default(), data: records{Realm: realm, Users: map[string]Resource{}, Groups: map[string]Resource{}, Versions: map[string]uint64{}}}
	ok, err := d.lock.TryLock()
	if err != nil || !ok {
		return nil, fmt.Errorf("directory lock unavailable: %v", err)
	}
	var saved records
	err = readPrivate(path, &saved)
	if err == nil {
		// Older snapshots could contain the same member more than once.
		// Normalize before publishing and persist with the next normal write.
		for id, group := range saved.Groups {
			if members := uniqueMembers(group.Members); len(members) != len(group.Members) {
				group.Members = members
				saved.Groups[id] = group
			}
		}
		d.data = saved
	}
	if errors.Is(err, os.ErrNotExist) {
		err = d.commit(d.data)
	}
	if err != nil || d.data.Realm != realm || d.data.Users == nil || d.data.Groups == nil {
		d.Close()
		return nil, fmt.Errorf("directory invalid or provider changed: %v", err)
	}
	return d, nil
}
func (d *Directory) Close() error {
	// Finish the current snapshot before handing the file to another process.
	// Queued calls must not republish our old in-memory directory.
	d.mu.Lock()
	defer d.mu.Unlock()
	d.broken = true
	return d.lock.Unlock()
}
func (d *Directory) commit(next records) error {
	if err := writePrivate(d.file, next); err != nil {
		if errors.Is(err, ErrCapacity) {
			return ErrCapacity
		}
		// The rename may be visible even if the following directory sync failed.
		// Stop authorizing from an uncertain snapshot until it can be reopened.
		d.broken = true
		return err
	}
	// Apply publishes one change at a time. IDs never change in place.
	if len(d.data.Users) != len(next.Users) {
		d.userOrder = resourceOrder{}
	}
	if len(d.data.Groups) != len(next.Groups) {
		d.groupOrder = resourceOrder{}
	}
	d.data = next
	return nil
}
func (d *Directory) Lookup(ctx context.Context, subject string) (Identity, uint64, bool) {
	id, version, err := d.LookupChecked(ctx, subject)
	return id, version, err == nil
}

func (d *Directory) LookupChecked(ctx context.Context, subject string) (Identity, uint64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.broken || ctx.Err() != nil {
		return Identity{}, 0, ErrUnavailable
	}
	if subject == "" {
		return Identity{}, 0, ErrInvalidGrant
	}
	for _, u := range d.data.Users {
		if u.External != subject || u.Active == nil || !*u.Active {
			continue
		}
		out := Identity{Subject: u.ID, Attributes: map[string]string{}}
		if u.Region != "" {
			out.Attributes["attr_region"] = u.Region
		}
		for _, g := range d.data.Groups {
			if slices.Contains(g.Members, Member{u.ID}) {
				out.Groups = append(out.Groups, g.External)
			}
		}
		sort.Strings(out.Groups)
		return out, d.data.Versions[u.ID], nil
	}
	return Identity{}, 0, ErrInvalidGrant
}
func send(w http.ResponseWriter, status int, data any) {
	w.WriteHeader(status)
	if status != 204 {
		_ = json.NewEncoder(w).Encode(data)
	}
}
func scimError(w http.ResponseWriter, status int) {
	send(w, status, map[string]any{"schemas": []string{message + "Error"}, "status": strconv.Itoa(status), "detail": http.StatusText(status)})
}

type scimHandler struct {
	store DirectoryStore
	token [32]byte
	audit *slog.Logger
}

func (d *Directory) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	scimHandler{d, d.token, d.audit}.ServeHTTP(w, r)
}

func invalidBody(w http.ResponseWriter, err error) {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		scimError(w, 413)
	} else {
		scimError(w, 400)
	}
}

// A JSON decoder accepts a stream of values. SCIM accepts one document.
// Read through trailing whitespace so MaxBytesReader counts it as well.
func decodeSCIMBody(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(new(struct{})); err != io.EOF {
		if err == nil {
			return ErrInvalid
		}
		return err
	}
	return nil
}

func scimFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		scimError(w, 404)
	case errors.Is(err, ErrConflict):
		scimError(w, 409)
	case errors.Is(err, ErrCapacity):
		scimError(w, http.StatusRequestEntityTooLarge)
	case errors.Is(err, ErrInvalid):
		scimError(w, 400)
	default:
		scimError(w, 503)
	}
}

// id and schemas are always returned. Decide which fields we need before
// reading a group so metadata requests never materialize its roster.
type projection struct {
	include bool
	fields  map[string]bool
}

func (p projection) wants(name string) bool {
	return p.include == p.fields[name]
}

func (p projection) project(item Resource, schemas []string) Resource {
	item.Schemas = schemas
	if !p.wants("externalid") {
		item.External = ""
	}
	if !p.wants("username") {
		item.Name = ""
	}
	if !p.wants("displayname") {
		item.Display = ""
	}
	if !p.wants("active") {
		item.Active = nil
	}
	if !p.wants("members") {
		item.Members = nil
	}
	if !p.wants("region") {
		item.Region = ""
	}
	return item
}

func (d scimHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/scim+json")
	w.Header().Set("Cache-Control", "no-store")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	sum := sha256.Sum256([]byte(token))
	if !ok || subtle.ConstantTimeCompare(sum[:], d.token[:]) != 1 {
		scimError(w, 401)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
	kind, id, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/scim/v2/"), "/")
	if r.Method == "GET" && discovery(w, kind, id) {
		return
	}
	if kind != "Users" && kind != "Groups" {
		scimError(w, 404)
		return
	}
	ctx := r.Context()
	// Start the budget before decoding a patch or reading its revision.
	// The native adapter's retries inherit this deadline, leaving time
	// for the response within the server's 30-second write timeout.
	if kind == string(Groups) && r.Method != http.MethodGet {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, rosterTimeout)
		defer cancel()
	}
	change := DirectoryChange{Kind: ResourceKind(kind), ID: id}
	schemas := []string{schema + strings.TrimSuffix(kind, "s")}
	var err error
	query := r.URL.Query()
	attrs := projection{include: query.Has("attributes")}
	values := query["excludedAttributes"]
	if attrs.include {
		if query.Has("excludedAttributes") {
			scimError(w, 400)
			return
		}
		values = query["attributes"]
	}
	if len(values) > 0 {
		attrs.fields = make(map[string]bool)
		for _, value := range values {
			for _, field := range strings.Split(value, ",") {
				name := strings.ToLower(strings.TrimSpace(field))
				name = strings.TrimPrefix(name, strings.ToLower(schemas[0])+":")
				if name == "members.value" {
					name = "members"
				}
				attrs.fields[name] = true
			}
		}
	}
	omitMembers := change.Kind == Groups && !attrs.wants("members")
	groups, patchable := d.store.(MembershipStore)
	patchable = patchable && change.Kind == Groups
	var ops []operation
	var delta MembershipChange
	var replace bool
	if r.Method == "PATCH" {
		ops, err = decodePatch(r)
		if id == "" || err != nil {
			invalidBody(w, err)
			return
		}
		if change.Kind == Groups {
			delta, replace, err = membershipDelta(ops)
			if err != nil {
				scimFailure(w, err)
				return
			}
		}
	}
	echoMembers := r.Method == "PATCH" && attrs.include && !omitMembers && !replace
	if echoMembers && patchable {
		if projected, ok := groups.(ProjectedMembershipStore); ok {
			item, err := projected.PatchMembersAndRead(ctx, id, delta)
			if err != nil {
				scimFailure(w, err)
				return
			}
			d.audit.Info("SCIM mutation", "method", r.Method, "kind", kind, "id", id)
			send(w, 200, attrs.project(item, schemas))
			return
		}
		patchable = false
	}
	if id != "" {
		if patchable && (omitMembers || r.Method != "GET") {
			change.Resource, change.Revision, err = groups.ReadGroupMetadata(ctx, id)
		} else {
			change.Resource, change.Revision, err = d.store.Read(ctx, change.Kind, id)
		}
		if err != nil {
			scimFailure(w, err)
			return
		}
	}
	status := 200
	switch r.Method {
	case "GET":
		if id != "" {
			send(w, 200, attrs.project(change.Resource, schemas))
			return
		}
		field, wanted, _, err := EqualityFilter(query.Get("filter"))
		if err != nil {
			scimError(w, 400)
			return
		}
		start, count := 1, 100
		if query.Has("startIndex") {
			start, err = strconv.Atoi(query.Get("startIndex"))
			if err != nil || start < 1 {
				scimError(w, 400)
				return
			}
		}
		if query.Has("count") {
			count, err = strconv.Atoi(query.Get("count"))
			if err != nil || count < 0 {
				scimError(w, 400)
				return
			}
		}
		page, total, err := d.store.List(ctx, DirectoryQuery{OmitMembers: omitMembers, Kind: change.Kind, Field: strings.ToLower(field), Value: wanted, Offset: start - 1, Limit: min(count, 200)})
		if err != nil {
			scimFailure(w, err)
			return
		}
		for i := range page {
			page[i] = attrs.project(page[i], schemas)
		}
		if page == nil {
			page = []Resource{}
		}
		send(w, 200, map[string]any{"schemas": []string{message + "ListResponse"}, "Resources": page, "totalResults": total, "startIndex": start, "itemsPerPage": len(page)})
		return
	case "POST", "PUT":
		var in Resource
		if err := decodeSCIMBody(r, &in); (r.Method == "POST") != (id == "") || err != nil {
			invalidBody(w, err)
			return
		}
		if !in.validFields(change.Kind) {
			scimError(w, http.StatusBadRequest)
			return
		}
		if id == "" {
			status = 201
		} else {
			if in.External == "" {
				in.External = change.Resource.External
			}
			if in.Active == nil {
				in.Active = change.Resource.Active
			}
		}
		change.Resource = in
	case "PATCH":
		if patchable && !replace {
			if delta.DisplayName != nil {
				change.Resource.Display = *delta.DisplayName
			}
			if err = groups.PatchMembers(ctx, id, change.Revision, delta); err != nil {
				scimFailure(w, err)
				return
			}
			d.audit.Info("SCIM mutation", "method", r.Method, "kind", kind, "id", id)
			if !attrs.include {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			send(w, 200, attrs.project(change.Resource, schemas))
			return
		}
		if change.Kind == Groups {
			if replace {
				change.Resource.Members = nil
			}
			delta.applyTo(&change.Resource)
			break
		}
		for _, op := range ops {
			if !applyProfile(&change.Resource, false, op) {
				scimError(w, 400)
				return
			}
		}
	case "DELETE":
		if id == "" {
			scimError(w, 404)
			return
		}
		status = 204
		change.Remove = true
	default:
		scimError(w, 405)
		return
	}
	change.Resource.Schemas = nil
	change.Resource.ID = change.ID
	item, err := d.store.Apply(ctx, change)
	if err != nil {
		scimFailure(w, err)
		return
	}
	item = attrs.project(item, schemas)
	d.audit.Info("SCIM mutation", "method", r.Method, "kind", kind, "id", item.ID)
	send(w, status, item)
}

func (r records) entries(kind ResourceKind) (map[string]Resource, error) {
	switch kind {
	case Users:
		return r.Users, nil
	case Groups:
		return r.Groups, nil
	default:
		return nil, ErrInvalid
	}
}
func (r Resource) clone() Resource {
	r.Schemas = slices.Clone(r.Schemas)
	r.Members = slices.Clone(r.Members)
	if r.Active != nil {
		v := *r.Active
		r.Active = &v
	}
	return r
}

func (d *Directory) Read(ctx context.Context, kind ResourceKind, id string) (Resource, uint64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.broken || ctx.Err() != nil {
		return Resource{}, 0, ErrUnavailable
	}
	entries, err := d.data.entries(kind)
	if err != nil {
		return Resource{}, 0, err
	}
	item, found := entries[id]
	if !found {
		return Resource{}, 0, ErrNotFound
	}
	return item.clone(), d.data.Revision, nil
}

func (d *Directory) List(ctx context.Context, q DirectoryQuery) ([]Resource, int, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.broken || ctx.Err() != nil {
		return nil, 0, ErrUnavailable
	}
	entries, err := d.data.entries(q.Kind)
	if err != nil || q.Offset < 0 || q.Limit < 0 || q.Limit > 200 {
		return nil, 0, ErrInvalid
	}
	order := &d.userOrder
	if q.Kind == Groups {
		order = &d.groupOrder
	}
	// Charge the raw profile and the wire size of each 43-byte generated
	// member ID before cloning. Always return one whole matching resource.
	// Once full, keep counting filtered matches without skipping a resource
	// to include a smaller one later in the sort order.
	const filePageBudget = 8 << 20
	const memberBytes = len(`{"value":""},`) + 43
	remaining := filePageBudget
	var page []Resource
	collect := func(item Resource) bool {
		if q.OmitMembers && q.Kind == Groups {
			item.Members = nil
		}
		cost := 256 + len(item.ID) + len(item.External) + len(item.Name) + len(item.Display) + len(item.Region) + memberBytes*len(item.Members)
		if cost > remaining && len(page) > 0 {
			remaining = 0
			return false
		}
		remaining -= cost
		page = append(page, item.clone())
		return true
	}
	switch q.Field {
	case "":
		if q.Limit == 0 || q.Offset >= len(entries) {
			return nil, len(entries), nil
		}
		ids := order.sorted(entries)[q.Offset:]
		ids = ids[:min(q.Limit, len(ids))]
		page = make([]Resource, 0, len(ids))
		for _, id := range ids {
			if !collect(entries[id]) {
				break
			}
		}
		return page, len(entries), nil
	case "id":
		item, ok := entries[q.Value]
		if !ok {
			return nil, 0, nil
		}
		if q.Limit == 0 || q.Offset != 0 {
			return nil, 1, nil
		}
		collect(item)
		return page, 1, nil
	case "username":
		if q.Kind == Groups {
			return nil, 0, nil
		}
	case "displayname", "externalid":
	default:
		return nil, 0, ErrInvalid
	}

	// Count every match but retain only the detached page. Single-result
	// filters and count-only queries need no ordering.
	total := 0
	visit := func(item Resource) {
		value := item.Display
		switch q.Field {
		case "username":
			value = item.Name
		case "externalid":
			value = item.External
		}
		if value != q.Value {
			return
		}
		total++
		if total > q.Offset && len(page) < q.Limit && remaining > 0 {
			collect(item)
		}
	}
	if q.Limit == 0 || q.Field == "externalid" || (q.Field == "username" && q.Kind == Users) {
		for _, item := range entries {
			visit(item)
		}
	} else {
		for _, id := range order.sorted(entries) {
			visit(entries[id])
		}
	}
	return page, total, nil
}

// Compact a detached roster in first-occurrence order, in linear time.
func uniqueMembers(members []Member) []Member {
	if len(members) < 2 {
		return members
	}
	seen := make(map[string]struct{}, len(members))
	return slices.DeleteFunc(members, func(m Member) bool {
		if _, duplicate := seen[m.Value]; duplicate {
			return true
		}
		seen[m.Value] = struct{}{}
		return false
	})
}

func (d *Directory) Apply(ctx context.Context, change DirectoryChange) (Resource, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.broken || ctx.Err() != nil || d.data.Revision == ^uint64(0) {
		return Resource{}, ErrUnavailable
	}
	// Published records are immutable. Copy only the maps we edit and
	// detach any nested slice before changing its backing array.
	next := d.data
	if change.Kind == Groups {
		next.Groups = maps.Clone(next.Groups)
	} else {
		next.Users = maps.Clone(next.Users)
	}
	entries, err := next.entries(change.Kind)
	if err != nil {
		return Resource{}, err
	}
	id, item, group := change.ID, change.Resource.clone(), change.Kind == Groups
	if id == "" {
		if change.Remove || change.Revision != 0 {
			return Resource{}, ErrInvalid
		}
		id = RandomID()
	} else {
		prior, exists := entries[id]
		if !exists {
			return Resource{}, ErrNotFound
		}
		if change.Revision != next.Revision {
			return Resource{}, ErrConflict
		}
		if change.Remove {
			item = prior
		}
		if item.External != prior.External {
			return Resource{}, ErrConflict
		}
		if item.Active == nil {
			item.Active = prior.Active
		}
	}
	item.ID = id
	item.Schemas = nil
	if !group && (change.Remove || item.Active == nil) {
		active := !change.Remove
		item.Active = &active
	}
	if !change.Remove && !item.validFields(change.Kind) {
		return Resource{}, ErrInvalid
	}
	if item.External == "" || (group && (reservedGroup(item.External) || item.Display == "")) || (!group && item.Name == "") {
		return Resource{}, ErrInvalid
	}
	for _, other := range entries {
		if other.ID != id && (other.External == item.External || (!group && other.Name == item.Name)) {
			return Resource{}, ErrConflict
		}
	}
	if group && change.Remove {
		delete(entries, id)
	} else {
		if len(uniqueMembers(item.Members)) != len(item.Members) {
			return Resource{}, ErrInvalid
		}
		for _, member := range item.Members {
			u, ok := next.Users[member.Value]
			if !ok || u.Active == nil || !*u.Active {
				return Resource{}, ErrInvalid
			}
		}
		entries[id] = item
	}
	if !group && !*item.Active {
		next.Versions = maps.Clone(next.Versions)
		if next.Versions == nil {
			next.Versions = map[string]uint64{}
		}
		if next.Versions[id] == ^uint64(0) {
			return Resource{}, ErrUnavailable
		}
		next.Versions[id]++
		next.Groups = maps.Clone(next.Groups)
		for key, g := range next.Groups {
			if !slices.Contains(g.Members, Member{id}) {
				continue
			}
			g.Members = slices.DeleteFunc(slices.Clone(g.Members), func(m Member) bool { return m.Value == id })
			next.Groups[key] = g
		}
	}
	next.Revision++
	if err := d.commit(next); err != nil {
		if errors.Is(err, ErrCapacity) {
			return Resource{}, ErrCapacity
		}
		return Resource{}, ErrUnavailable
	}
	return item.clone(), nil
}

func sendList[T any](w http.ResponseWriter, list []T, start, count int) {
	offset := min(start-1, len(list))
	page := list[offset:min(offset+count, len(list))]
	if page == nil {
		page = []T{}
	}
	send(w, 200, map[string]any{"schemas": []string{message + "ListResponse"}, "Resources": page, "totalResults": len(list), "startIndex": start, "itemsPerPage": len(page)})
}

// SCIMPatchOperation retains the wire value until the resource-specific
// parser knows its type. A removal without a value must still name a path.
type SCIMPatchOperation struct {
	Op    string          `json:"op"`
	Path  string          `json:"path,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
}

type operation = SCIMPatchOperation

// SCIMAttribute is one field of a pathless PATCH value.
type SCIMAttribute struct {
	Name  string
	Value json.RawMessage
}

// SCIMPatchAttributes decodes one nonempty object in wire order. A map
// loses exact duplicate keys and cannot order competing case variants.
func SCIMPatchAttributes(raw json.RawMessage) ([]SCIMAttribute, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return nil, ErrInvalid
	}
	seen := make(map[string]bool)
	var attributes []SCIMAttribute
	for dec.More() {
		token, err := dec.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, ErrInvalid
		}
		name := strings.ToLower(strings.TrimSpace(key))
		if name == "" || seen[name] {
			return nil, ErrInvalid
		}
		seen[name] = true
		attr := SCIMAttribute{Name: name}
		if err := dec.Decode(&attr.Value); err != nil {
			return nil, ErrInvalid
		}
		attributes = append(attributes, attr)
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') || len(attributes) == 0 {
		return nil, ErrInvalid
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrInvalid
	}
	return attributes, nil
}

// SCIMActive accepts JSON booleans and the quoted boolean spelling sent
// by some identity providers. Null is never a deactivation instruction.
func SCIMActive(raw json.RawMessage) (bool, error) {
	switch string(bytes.TrimSpace(raw)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		if strings.EqualFold(text, "false") {
			return false, nil
		}
		if strings.EqualFold(text, "true") {
			return true, nil
		}
	}
	return false, ErrInvalid
}

func decodePatch(r *http.Request) ([]operation, error) {
	var body struct{ Operations []operation }
	if err := decodeSCIMBody(r, &body); err != nil {
		return nil, err
	}
	var ops []operation
	err := WalkSCIMPatch(body.Operations, func(op, path string, value json.RawMessage) error {
		ops = append(ops, operation{op, path, value})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ops, nil
}

// WalkSCIMPatch validates operation envelopes before expanding pathless
// attributes. Accumulate a plan in visit and write only after the walk succeeds.
func WalkSCIMPatch(ops []SCIMPatchOperation, visit func(string, string, json.RawMessage) error) error {
	if len(ops) == 0 {
		return ErrInvalid
	}
	for _, op := range ops {
		method, path := strings.ToLower(strings.TrimSpace(op.Op)), strings.TrimSpace(op.Path)
		switch method {
		case "add", "replace":
			if len(op.Value) == 0 {
				return ErrInvalid
			}
		case "remove":
			if path == "" {
				return ErrInvalid
			}
		default:
			return ErrInvalid
		}
		if path != "" {
			if err := visit(method, path, op.Value); err != nil {
				return err
			}
			continue
		}
		fields, err := SCIMPatchAttributes(op.Value)
		if err != nil {
			return err
		}
		for _, field := range fields {
			if err := visit(method, field.Name, field.Value); err != nil {
				return err
			}
		}
	}
	return nil
}

// ParseSCIMMemberRemoval distinguishes a complete reset (no value) from a
// targeted removal (filtered path or explicit array). An empty array does
// nothing. Keep the JSON value raw so null can never mean a complete reset.
func ParseSCIMMemberRemoval(path string, value json.RawMessage) (members []Member, clear bool, err error) {
	path, filter, filtered := strings.Cut(strings.TrimSpace(path), "[")
	if !strings.EqualFold(path, "members") {
		return nil, false, ErrInvalid
	}
	// A filtered path does not excuse malformed input. Validate explicit
	// selections before choosing either form of removal.
	if len(value) != 0 {
		if json.Unmarshal(value, &members) != nil || members == nil {
			return nil, false, ErrInvalid
		}
		for _, member := range members {
			if member.Value == "" {
				return nil, false, ErrInvalid
			}
		}
	}
	if filtered {
		expression, closed := strings.CutSuffix(filter, "]")
		if !closed {
			return nil, false, ErrInvalid
		}
		field, id, present, e := equalityFilter(expression, true)
		if e != nil || !present || !strings.EqualFold(field, "value") || id == "" {
			return nil, false, ErrInvalid
		}
		if members == nil {
			return []Member{{Value: id}}, false, nil
		}
		// A redundant selection must agree with the path. An explicit
		// empty selection is still a no-op, never a whole-roster reset.
		for _, member := range members {
			if member.Value != id {
				return nil, false, ErrInvalid
			}
		}
	}
	return members, members == nil, nil
}

func memberOp(o operation) (op string, members []Member, clear bool, err error) {
	op = strings.ToLower(o.Op)
	if op == "remove" {
		members, clear, err = ParseSCIMMemberRemoval(o.Path, o.Value)
		return
	}
	if !strings.EqualFold(o.Path, "members") || (op != "add" && op != "replace") {
		return "", nil, false, ErrInvalid
	}
	if json.Unmarshal(o.Value, &members) != nil || members == nil {
		return "", nil, false, ErrInvalid
	}
	return op, members, op == "replace", nil
}

// Fold once in request order. Each entry names a live addition's index or
// -1 for removal. Resetting the roster discards all earlier membership edits,
// but keeps profile changes and still validates the entire operation list.
func membershipDelta(ops []operation) (MembershipChange, bool, error) {
	var delta MembershipChange
	replace := false
	positions := make(map[string]int)
	for _, o := range ops {
		if strings.EqualFold(o.Path, "displayName") {
			var profile Resource
			if !applyProfile(&profile, true, o) || profile.Display == "" {
				return delta, false, ErrInvalid
			}
			delta.DisplayName = &profile.Display
			continue
		}
		op, members, reset, err := memberOp(o)
		if err != nil {
			return delta, false, err
		}
		if reset {
			replace = true
			positions = make(map[string]int, len(members))
			delta.Add = delta.Add[:0]
		}
		for _, m := range members {
			id := m.Value
			if id == "" {
				return delta, false, ErrInvalid
			}
			pos, found := positions[id]
			if op == "remove" {
				if found && pos >= 0 {
					delta.Add[pos] = ""
				}
				positions[id] = -1
			} else if !found || pos < 0 {
				positions[id] = len(delta.Add)
				delta.Add = append(delta.Add, id)
			}
		}
	}
	delta.Add = slices.DeleteFunc(delta.Add, func(id string) bool { return id == "" })
	if !replace {
		for id, pos := range positions {
			if pos < 0 {
				delta.Remove = append(delta.Remove, id)
			}
		}
	}
	return delta, replace, nil
}

// Apply the disjoint edits to a detached snapshot, preserving the order
// of retained members and appending new members in request order.
func (d MembershipChange) applyTo(r *Resource) {
	if d.DisplayName != nil {
		r.Display = *d.DisplayName
	}
	if len(d.Add)+len(d.Remove) == 0 {
		return
	}
	var edits map[string]bool
	if len(r.Members) != 0 {
		edits = make(map[string]bool, len(d.Add)+len(d.Remove))
		for _, id := range d.Add {
			edits[id] = true
		}
		for _, id := range d.Remove {
			edits[id] = false
		}
		r.Members = slices.DeleteFunc(r.Members, func(m Member) bool {
			add, changed := edits[m.Value]
			// Consume an addition only. A removal applies to every copy.
			if add {
				delete(edits, m.Value)
			}
			return changed && !add
		})
	}
	r.Members = slices.Grow(r.Members, len(d.Add))
	for _, id := range d.Add {
		if edits == nil || edits[id] {
			r.Members = append(r.Members, Member{Value: id})
		}
	}
}

func applyProfile(res *Resource, group bool, o operation) bool {
	op := strings.ToLower(o.Op)
	if op != "add" && op != "replace" {
		return false
	}
	if string(o.Value) == "null" {
		return false
	}
	switch strings.ToLower(o.Path) {
	case "active":
		active, err := SCIMActive(o.Value)
		if err != nil {
			return false
		}
		res.Active = &active
		return !group
	case "username":
		return !group && json.Unmarshal(o.Value, &res.Name) == nil
	case "displayname":
		return json.Unmarshal(o.Value, &res.Display) == nil
	case "region":
		return !group && json.Unmarshal(o.Value, &res.Region) == nil
	}
	return false
}
