package identity

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
type records struct {
	Revision      uint64
	Realm         string
	Versions      map[string]uint64
	Users, Groups map[string]Resource
}
type Directory struct {
	broken bool
	mu     sync.Mutex
	file   string
	lock   *flock.Flock
	data   records
	token  [32]byte
	audit  *slog.Logger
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
func (d *Directory) Close() error { return d.lock.Unlock() }
func (d *Directory) commit(next records) error {
	if err := writePrivate(d.file, next); err != nil {
		// The rename may be visible even if the following directory sync failed.
		// Stop authorizing from an uncertain snapshot until it can be reopened.
		d.broken = true
		return err
	}
	d.data = next
	return nil
}
func (d *Directory) Lookup(ctx context.Context, subject string) (Identity, uint64, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.broken || ctx.Err() != nil || subject == "" {
		return Identity{}, 0, false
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
		return out, d.data.Versions[u.ID], true
	}
	return Identity{}, 0, false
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

func scimFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		scimError(w, 404)
	case errors.Is(err, ErrConflict):
		scimError(w, 409)
	case errors.Is(err, ErrInvalid):
		scimError(w, 400)
	default:
		scimError(w, 503)
	}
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
	change := DirectoryChange{Kind: ResourceKind(kind), ID: id}
	schemas := []string{schema + strings.TrimSuffix(kind, "s")}
	var err error
	if id != "" {
		change.Resource, change.Revision, err = d.store.Read(ctx, change.Kind, id)
		if err != nil {
			scimFailure(w, err)
			return
		}
	}
	status := 200
	switch r.Method {
	case "GET":
		query := r.URL.Query()
		omitMembers := false
		if change.Kind == Groups {
			for _, attr := range strings.Split(query.Get("excludedAttributes"), ",") {
				if strings.EqualFold(strings.TrimSpace(attr), "members") {
					omitMembers = true
					break
				}
			}
		}
		if id != "" {
			change.Resource.Schemas = schemas
			if omitMembers {
				change.Resource.Members = nil
			}
			send(w, 200, change.Resource)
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
			page[i].Schemas = schemas
		}
		if page == nil {
			page = []Resource{}
		}
		send(w, 200, map[string]any{"schemas": []string{message + "ListResponse"}, "Resources": page, "totalResults": total, "startIndex": start, "itemsPerPage": len(page)})
		return
	case "POST", "PUT":
		var in Resource
		if (r.Method == "POST") != (id == "") || json.NewDecoder(r.Body).Decode(&in) != nil {
			scimError(w, 400)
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
		if id == "" || !patch(r, &change.Resource, kind == "Groups") {
			scimError(w, 400)
			return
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
	item.Schemas = schemas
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
	d.mu.Lock()
	defer d.mu.Unlock()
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
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.broken || ctx.Err() != nil {
		return nil, 0, ErrUnavailable
	}
	entries, err := d.data.entries(q.Kind)
	if err != nil || q.Offset < 0 || q.Limit < 0 || q.Limit > 200 {
		return nil, 0, ErrInvalid
	}
	switch q.Field {
	case "", "username", "displayname", "externalid", "id":
	default:
		return nil, 0, ErrInvalid
	}
	var list []Resource
	for _, e := range entries {
		if q.Field == "" || map[string]string{"username": e.Name, "displayname": e.Display, "externalid": e.External, "id": e.ID}[q.Field] == q.Value {
			list = append(list, e)
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	offset := min(q.Offset, len(list))
	page := slices.Clip(list[offset:min(offset+q.Limit, len(list))])
	for i := range page {
		if q.OmitMembers && q.Kind == Groups {
			page[i].Members = nil
		}
		page[i] = page[i].clone()
	}
	return page, len(list), nil
}

func (d *Directory) Apply(ctx context.Context, change DirectoryChange) (Resource, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.broken || ctx.Err() != nil || d.data.Revision == ^uint64(0) {
		return Resource{}, ErrUnavailable
	}
	var next records
	data, err := json.Marshal(d.data)
	if err != nil || json.Unmarshal(data, &next) != nil {
		return Resource{}, ErrUnavailable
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
	if item.External == "" || (group && (reservedGroup(item.External) || item.Display == "" || item.Active != nil)) || (!group && (item.Name == "" || len(item.Members) > 0)) {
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
		for _, member := range item.Members {
			u, ok := next.Users[member.Value]
			if !ok || u.Active == nil || !*u.Active {
				return Resource{}, ErrInvalid
			}
		}
		entries[id] = item
	}
	if !group && !*item.Active {
		if next.Versions == nil {
			next.Versions = map[string]uint64{}
		}
		if next.Versions[id] == ^uint64(0) {
			return Resource{}, ErrUnavailable
		}
		next.Versions[id]++
		for key, g := range next.Groups {
			g.Members = slices.DeleteFunc(g.Members, func(m Member) bool { return m.Value == id })
			next.Groups[key] = g
		}
	}
	next.Revision++
	if err := d.commit(next); err != nil {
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

type operation struct {
	Op, Path string
	Value    json.RawMessage
}

func patch(r *http.Request, res *Resource, group bool) bool {
	var body struct{ Operations []operation }
	if json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Operations) == 0 {
		return false
	}
	for _, op := range body.Operations {
		if op.Path == "" {
			var fields map[string]json.RawMessage
			if json.Unmarshal(op.Value, &fields) != nil || len(fields) == 0 {
				return false
			}
			for k, v := range fields {
				if !apply(res, group, operation{op.Op, k, v}) {
					return false
				}
			}
		} else if !apply(res, group, op) {
			return false
		}
	}
	return true
}
func apply(res *Resource, group bool, o operation) bool {
	op := strings.ToLower(o.Op)
	if op != "add" && op != "replace" && op != "remove" {
		return false
	}
	if group && op == "remove" && strings.HasPrefix(o.Path, "members[value eq ") && strings.HasSuffix(o.Path, "]") {
		id, err := strconv.Unquote(o.Path[len("members[value eq ") : len(o.Path)-1])
		if err != nil {
			return false
		}
		res.Members = slices.DeleteFunc(res.Members, func(m Member) bool { return m.Value == id })
		return true
	}
	if group && strings.EqualFold(o.Path, "members") {
		var members []Member
		if len(o.Value) > 0 && json.Unmarshal(o.Value, &members) != nil {
			return false
		}
		if op == "replace" || (op == "remove" && len(o.Value) == 0) {
			res.Members = nil
		}
		if len(members) == 0 {
			return true
		}
		if op == "remove" {
			removed := make(map[Member]bool, len(members))
			for _, m := range members {
				removed[m] = true
			}
			res.Members = slices.DeleteFunc(res.Members, func(m Member) bool { return removed[m] })
			return true
		}
		seen := make(map[Member]bool, len(res.Members)+len(members))
		for _, m := range res.Members {
			seen[m] = true
		}
		for _, m := range members {
			if !seen[m] {
				seen[m] = true
				res.Members = append(res.Members, m)
			}
		}
		return true
	}
	if op == "remove" || string(o.Value) == "null" {
		return false
	}
	switch strings.ToLower(o.Path) {
	case "active":
		var active bool
		if json.Unmarshal(o.Value, &active) != nil {
			var s string
			if json.Unmarshal(o.Value, &s) != nil || (!strings.EqualFold(s, "true") && !strings.EqualFold(s, "false")) {
				return false
			}
			active = strings.EqualFold(s, "true")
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
