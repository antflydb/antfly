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
	"path/filepath"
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
	Realm         string
	Versions      map[string]uint64
	Users, Groups map[string]Resource
}
type Directory struct {
	mu    sync.Mutex
	file  string
	lock  *flock.Flock
	data  records
	token [32]byte
	audit *slog.Logger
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
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		err = d.commit(d.data)
	} else if err == nil {
		err = json.Unmarshal(raw, &d.data)
	}
	if err != nil || d.data.Realm != realm || d.data.Users == nil || d.data.Groups == nil {
		d.Close()
		return nil, fmt.Errorf("directory invalid or provider changed: %v", err)
	}
	return d, nil
}
func (d *Directory) Close() error { return d.lock.Unlock() }
func (d *Directory) commit(next records) error {
	f, err := os.CreateTemp(filepath.Dir(d.file), ".identity-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(next)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), d.file); err != nil {
		return err
	}
	d.data = next
	return nil
}
func (d *Directory) Lookup(_ context.Context, subject string) (Identity, uint64, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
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
func (d *Directory) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	d.mu.Lock()
	defer d.mu.Unlock()
	if kind != "Users" && kind != "Groups" {
		scimError(w, 404)
		return
	}
	group := kind == "Groups"
	entries := d.data.Users
	if group {
		entries = d.data.Groups
	}
	item, exists := entries[id]
	if id != "" && !exists {
		scimError(w, 404)
		return
	}
	if r.Method == "GET" {
		if exists {
			send(w, 200, item)
			return
		}
		query := r.URL.Query()
		var list []Resource
		field, wanted, filtered, err := EqualityFilter(query.Get("filter"))
		field = strings.ToLower(field)
		if err != nil || (filtered && field != "username" && field != "displayname" && field != "externalid" && field != "id") {
			scimError(w, 400)
			return
		}
		for _, e := range entries {
			if !filtered || map[string]string{"username": e.Name, "displayname": e.Display, "externalid": e.External, "id": e.ID}[field] == wanted {
				list = append(list, e)
			}
		}
		sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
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
		sendList(w, list, start, min(count, 200))
		return
	}
	// Stage the full mutation before publishing either the file or the snapshot.
	var next records
	data, err := json.Marshal(d.data)
	if err != nil || json.Unmarshal(data, &next) != nil {
		scimError(w, 500)
		return
	}
	entries = next.Users
	if group {
		entries = next.Groups
	}
	item = entries[id]
	code := 200
	switch r.Method {
	case "POST", "PUT":
		if (r.Method == "POST") != (!exists) {
			scimError(w, 400)
			return
		}
		var in Resource
		if json.NewDecoder(r.Body).Decode(&in) != nil {
			scimError(w, 400)
			return
		}
		if exists {
			if in.External == "" {
				in.External = item.External
			}
			if in.External != item.External {
				scimError(w, 409)
				return
			}
			if in.Active == nil {
				in.Active = item.Active
			}
		} else {
			id = RandomID()
			code = 201
		}
		in.ID = id
		in.Schemas = []string{schema + strings.TrimSuffix(kind, "s")}
		if !group && in.Active == nil {
			v := true
			in.Active = &v
		}
		item = in
	case "PATCH":
		if !exists || !patch(r, &item, group) {
			scimError(w, 400)
			return
		}
	case "DELETE":
		if !exists {
			scimError(w, 404)
			return
		}
		code = 204
		if !group {
			inactive := false
			item.Active = &inactive
		}
	default:
		scimError(w, 405)
		return
	}
	if item.External == "" || (group && reservedGroup(item.External)) || (!group && (item.Name == "" || len(item.Members) > 0)) || (group && (item.Display == "" || item.Active != nil)) {
		scimError(w, 400)
		return
	}
	for _, other := range entries {
		if other.ID != id && (other.External == item.External || (!group && other.Name == item.Name)) {
			scimError(w, 409)
			return
		}
	}
	if group {
		for _, m := range item.Members {
			u, ok := next.Users[m.Value]
			if !ok || u.Active == nil || !*u.Active {
				scimError(w, 400)
				return
			}
		}
		if code == 204 {
			delete(entries, id)
		} else {
			entries[id] = item
		}
	} else {
		entries[id] = item
		if !*item.Active {
			if next.Versions == nil {
				next.Versions = map[string]uint64{}
			}
			next.Versions[id]++
			for k, g := range next.Groups {
				g.Members = slices.DeleteFunc(g.Members, func(m Member) bool { return m.Value == id })
				next.Groups[k] = g
			}
		}
	}
	if err := d.commit(next); err != nil {
		scimError(w, 500)
		return
	}
	d.audit.Info("SCIM mutation", "method", r.Method, "kind", kind, "id", id)
	send(w, code, item)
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
		for _, v := range members {
			if op == "remove" {
				res.Members = slices.DeleteFunc(res.Members, func(m Member) bool { return m == v })
			} else if !slices.Contains(res.Members, v) {
				res.Members = append(res.Members, v)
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
