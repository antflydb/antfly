package identity

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func patchGroup(t *testing.T, store DirectoryStore, id, query, operations string) *httptest.ResponseRecorder {
	t.Helper()
	h := scimHandler{store: store, token: sha256.Sum256([]byte("fixture")), audit: slog.Default()}
	req := httptest.NewRequest("PATCH", "/scim/v2/Groups/"+id+query, strings.NewReader(`{"Operations":[`+operations+`]}`))
	req.Header.Set("Authorization", "Bearer fixture")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestSCIMDuplicateRosterWriteIsAtomic(t *testing.T) {
	d, request := scimFixture(t)
	user := request("POST", "Users", `{"externalId":"u","userName":"alice"}`, 201)["id"].(string)
	duplicates := fmt.Sprintf(`{"externalId":"eng","displayName":"Bad","members":[{"value":%q},{"value":%q}]}`, user, user)
	request("POST", "Groups", duplicates, 400)
	id := request("POST", "Groups", `{"externalId":"eng","displayName":"Eng"}`, 201)["id"].(string)
	_, before, err := d.Read(t.Context(), Groups, id)
	if err != nil {
		t.Fatal(err)
	}
	request("PUT", "Groups/"+id, duplicates, 400)
	group, after, err := d.Read(t.Context(), Groups, id)
	if err != nil || after != before || group.Display != "Eng" || len(group.Members) != 0 {
		t.Fatal(group, before, after, err)
	}
	// Repeated additions are still idempotent incremental edits.
	request("PATCH", "Groups/"+id, fmt.Sprintf(`{"Operations":[{"op":"add","path":"members","value":[{"value":%q},{"value":%q}]}]}`, user, user), 200)
	group, _, err = d.Read(t.Context(), Groups, id)
	if err != nil || !slices.Equal(group.Members, []Member{{user}}) {
		t.Fatal(group, err)
	}
}

func TestSCIMMemberPathUsesCaseInsensitiveFilterAndExactID(t *testing.T) {
	d, request := scimFixture(t)
	uid := request("POST", "Users", `{"externalId":"u","userName":"alice"}`, 201)["id"].(string)
	gid := request("POST", "Groups", fmt.Sprintf(`{"externalId":"g","displayName":"Readers","members":[{"value":%q}]}`, uid), 201)["id"].(string)
	for _, path := range []string{`members[display eq "a"]`, `members[value ne "a"]`, `members[value eq a]`, `members[value eq ""]`, `members[value eq "a"`, `members[value eq "a" or value eq "b"]`} {
		w := patchGroup(t, d, gid, "", fmt.Sprintf(`{"op":"remove","path":%q}`, path))
		if w.Code != 400 {
			t.Fatalf("invalid path %q returned %d", path, w.Code)
		}
	}
	raw, err := json.Marshal(fmt.Sprintf(`MeMbers[VaLuE  EQ  %q]`, uid))
	if err != nil {
		t.Fatal(err)
	}
	w := patchGroup(t, d, gid, "", fmt.Sprintf(`{"op":"REMOVE","path":%s}`, raw))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	group, _, err := d.Read(t.Context(), Groups, gid)
	if err != nil || len(group.Members) != 0 {
		t.Fatal(group, err)
	}
	delta, _, err := membershipDelta([]operation{{"remove", `members[VALUE EQ "AbC\/x  Y"]`, nil}})
	if err != nil || !slices.Equal(delta.Remove, []string{"AbC/x  Y"}) {
		t.Fatal(delta, err)
	}
}

func TestLegacyDuplicateMembersRemoved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "directory")
	g := Resource{ID: "g", External: "eng", Display: "Eng", Members: []Member{{"a"}, {"b"}, {"a"}, {"b"}}}
	if err := writePrivate(path, records{
		Realm: "test", Revision: 7, Groups: map[string]Resource{"g": g},
		Users: map[string]Resource{
			"a": {ID: "a", External: "alice", Name: "Alice", Active: new(true)},
			"b": {ID: "b", External: "bob", Name: "Bob", Active: new(true)},
		},
	}); err != nil {
		t.Fatal(err)
	}
	d, err := OpenDirectory(path, "test", RandomID())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	group, rev, err := d.Read(t.Context(), Groups, "g")
	if err != nil || rev != 7 || !slices.Equal(group.Members, []Member{{"a"}, {"b"}}) {
		t.Fatal(group, rev, err)
	}
	if w := patchGroup(t, d, "g", "", `{"op":"remove","path":"members","value":[{"value":"a"}]}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	who, _, ok := d.Lookup(t.Context(), "alice")
	var saved records
	if err := readPrivate(path, &saved); err != nil || !ok || len(who.Groups) != 0 || !slices.Equal(saved.Groups["g"].Members, []Member{{"b"}}) {
		t.Fatal(who, saved, err)
	}
	// Custom stores can supply a detached roster without open-time cleanup.
	MembershipChange{Remove: []string{"a"}}.applyTo(&g)
	if !slices.Equal(g.Members, []Member{{"b"}, {"b"}}) {
		t.Fatal(g.Members)
	}
}

func TestGroupPatchValidationBeforeWrite(t *testing.T) {
	store := testStore(t)
	user, err := store.Apply(t.Context(), DirectoryChange{Kind: Users, Resource: Resource{External: "subject", Name: "alice"}})
	if err != nil {
		t.Fatal(err)
	}
	group, err := store.Apply(t.Context(), DirectoryChange{Kind: Groups, Resource: Resource{External: "eng", Display: "Engineering", Members: []Member{{user.ID}}}})
	if err != nil {
		t.Fatal(err)
	}
	_, rev, err := store.Read(t.Context(), Groups, group.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, ops := range []string{
		`{"op":"replace","path":"members"}`,
		`{"op":"replace","path":"members","value":null}`,
		`{"op":"replace","value":{"members":null}}`,
		`{"op":"replace","value":{"members":[],"Members":[]}}`,
		`{"op":"replace","value":{"members":[],"members":[]}}`,
		`{"op":"add","value":{"DisplayName":"x","displayName":"y"}}`,
		`{"op":"add","path":"members"}`,
		`{"op":"remove","path":"members","value":null}`,
		fmt.Sprintf(`{"op":"replace","path":"displayName","value":"Changed"},{"op":"remove","path":"members[value eq \"%s\"]","value":null}`, user.ID),
		`{"op":"remove","path":"members"},{"op":"add","path":"members","value":[{}]}`,
		`{"op":"add","path":"members","value":null},{"op":"replace","path":"members","value":[]}`,
	} {
		for _, backend := range []DirectoryStore{store, &nativeStore{}} {
			if w := patchGroup(t, backend, group.ID, "", ops); w.Code != 400 {
				t.Fatalf("%s: %d", ops, w.Code)
			}
		}
	}
	got, after, err := store.Read(t.Context(), Groups, group.ID)
	if err != nil || after != rev || got.Display != group.Display || !slices.Equal(got.Members, group.Members) {
		t.Fatal(got, after, err)
	}
	if w := patchGroup(t, store, group.ID, "", `{"op":"replace","path":"members","value":[]}`); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	got, _, err = store.Read(t.Context(), Groups, group.ID)
	if err != nil || len(got.Members) != 0 {
		t.Fatal(got, err)
	}
}

func TestGroupPatchOrderedResets(t *testing.T) {
	delta, reset, err := membershipDelta([]operation{
		{"add", "members", json.RawMessage(`[{"value":"ignored"}]`)},
		{"replace", "displayName", json.RawMessage(`"New"`)},
		{"remove", "members", nil},
		{"add", "members", json.RawMessage(`[{"value":"also-ignored"}]`)},
		{"replace", "members", json.RawMessage(`[{"value":"a"},{"value":"b"},{"value":"a"}]`)},
		{"remove", `members[value eq "a"]`, nil},
		{"add", "members", json.RawMessage(`[{"value":"c"},{"value":"a"},{"value":"c"}]`)},
	})
	var r Resource
	delta.applyTo(&r)
	if err != nil || !reset || len(delta.Remove) != 0 || r.Display != "New" || !slices.Equal(r.Members, []Member{{"b"}, {"c"}, {"a"}}) {
		t.Fatal(r, reset, delta, err)
	}
}

func TestProjectedPatchSnapshot(t *testing.T) {
	group, added, retained := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	for _, tc := range []struct {
		name             string
		response, status int
	}{
		{"committed projection", 200, 200},
		{"group changed", 409, 409},
		{"ambiguous failure", 503, 503},
		{"missing projection", 200, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads, writes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					reads.Add(1)
					if r.URL.Query().Get("members") != "false" {
						t.Error("fetched full roster before commit")
					}
					row := nativeResource{ID: group, ExternalID: "eng", DisplayName: "Group"}
					send(w, 200, nativePage{Revision: "9", Total: 1, Items: []nativeResource{row}})
					return
				}
				writes.Add(1)
				var req struct {
					Expected *string `json:"expected_revision"`
					Revision string  `json:"resource_revision"`
					Change   struct {
						ReturnGroup bool `json:"return_group"`
					}
				}
				if json.NewDecoder(r.Body).Decode(&req) != nil || req.Expected != nil || req.Revision != "9" || !req.Change.ReturnGroup {
					t.Error("missing scoped projection request")
				}
				result := provisionResult{ID: group, Revision: "42"}
				if tc.status == 200 {
					result.Group = &nativeResource{ID: group, ExternalID: "eng", DisplayName: "Group", Members: []string{retained, added}}
				}
				send(w, tc.response, result)
			}))
			defer server.Close()
			s := &nativeStore{base: server.URL + "/", client: server.Client()}
			w := patchGroup(t, s, group, "?attributes=members", fmt.Sprintf(`{"op":"add","path":"members","value":[{"value":%q}]}`, added))
			if w.Code != tc.status || writes.Load() != 1 || reads.Load() != 1 {
				t.Fatal(w.Body.String(), w.Code, writes.Load(), reads.Load())
			}
			if tc.status == 200 {
				var r Resource
				if json.Unmarshal(w.Body.Bytes(), &r) != nil || !slices.Equal(r.Members, []Member{{retained}, {added}}) {
					t.Fatal(w.Body.String())
				}
			}
		})
	}
}

func BenchmarkMixedRosterPatch(b *testing.B) {
	for _, n := range []int{1000, 2000, 4000, 8000} {
		ops := []operation{{"replace", "members", json.RawMessage("[]")}}
		for i := range n {
			ops = append(ops, operation{"add", "members", json.RawMessage(fmt.Sprintf(`[{"value":"%032x"}]`, i))})
		}
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				delta, reset, err := membershipDelta(ops)
				var r Resource
				delta.applyTo(&r)
				if err != nil || !reset || len(r.Members) != n {
					b.Fatal(err, len(r.Members))
				}
			}
		})
	}
}

func TestParseSCIMMemberRemoval(t *testing.T) {
	for _, tc := range []struct {
		path, value    string
		clear, invalid bool
		want           []Member
	}{
		{"members", "", true, false, nil},
		{"members", "[]", false, false, nil},
		{"MEMBERS", `[{"value":"a"},{"value":"b","display":"Bee"}]`, false, false, []Member{{"a"}, {"b"}}},
		{`members[value eq "a  b"]`, "", false, false, []Member{{"a  b"}}},
		{"members", "null", false, true, nil},
		{`members[value eq "a"]`, "null", false, true, nil},
		{`members[value eq "a"]`, "[{}]", false, true, nil},
		{`members[value eq "a"]`, "[]", false, false, nil},
		{`members[value eq "a"]`, `[{"value":"a"}]`, false, false, []Member{{"a"}}},
		{`members[value eq "a"]`, `[{"value":"b"}]`, false, true, nil},
		{"members", `[{"value":"a"},{}]`, false, true, nil},
		{"members[value eq abc]", "", false, true, nil},
	} {
		got, clear, err := ParseSCIMMemberRemoval(tc.path, json.RawMessage(tc.value))
		if (err != nil) != tc.invalid || clear != tc.clear || !slices.Equal(got, tc.want) {
			t.Fatalf("%s %s: got %v, clear=%t, err=%v", tc.path, tc.value, got, clear, err)
		}
	}
}

func TestSCIMPatchAttributes(t *testing.T) {
	fields, err := SCIMPatchAttributes(json.RawMessage(`{"UserName":"a","ACTIVE":"False"}`))
	if err != nil || len(fields) != 2 || fields[0].Name != "username" || fields[1].Name != "active" {
		t.Fatal(fields, err)
	}
	if active, err := SCIMActive(fields[1].Value); err != nil || active {
		t.Fatal(active, err)
	}
	for _, input := range []string{"null", "0", `"disabled"`} {
		if _, err := SCIMActive(json.RawMessage(input)); err == nil {
			t.Fatal(input)
		}
	}
}

func TestSCIMPathlessRemovalRollsBackEntirePatch(t *testing.T) {
	d, request := scimFixture(t)
	uid := request("POST", "Users", `{"externalId":"u","userName":"alice"}`, 201)["id"].(string)
	gid := request("POST", "Groups", fmt.Sprintf(`{"externalId":"g","displayName":"Readers","members":[{"value":%q}]}`, uid), 201)["id"].(string)
	_, rev, err := d.Read(t.Context(), Groups, gid)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", `"path":"  ",`, `"path":null,`} {
		w := patchGroup(t, d, gid, "", fmt.Sprintf(`{"op":"replace","path":"displayName","value":"Changed"},{"op":"remove",%s"value":{"members":[{"value":%q}]}}`, path, uid))
		got, after, err := d.Read(t.Context(), Groups, gid)
		if w.Code != 400 || err != nil || after != rev || got.Display != "Readers" || !slices.Equal(got.Members, []Member{{uid}}) {
			t.Fatal(path, w.Code, got, after, err)
		}
	}
}
