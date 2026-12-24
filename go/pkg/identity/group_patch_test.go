package identity

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
		`{"op":"add","path":"members"}`,
		`{"op":"remove","path":"members","value":null}`,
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
	if err != nil || after != rev || !slices.Equal(got.Members, group.Members) {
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
	group, old, added := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	for _, tc := range []struct {
		name                      string
		failure, status, attempts int
	}{
		{"deactivated during patch", 409, 200, 2},
		{"ambiguous failure", 503, 503, 1},
		{"sustained contention", 409, 409, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads, writes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					n := reads.Add(1)
					row := nativeResource{ID: group, ExternalID: "eng", DisplayName: "Group"}
					if n == 1 {
						row.Members = []string{old}
					}
					send(w, 200, nativePage{Revision: strconv.Itoa(int(n)), Total: 1, Items: []nativeResource{row}})
					return
				}
				n := writes.Add(1)
				var req map[string]json.RawMessage
				if json.NewDecoder(r.Body).Decode(&req) != nil || string(req["expected_revision"]) != strconv.Quote(strconv.Itoa(int(n))) || req["resource_revision"] != nil {
					t.Error("missing roster precondition")
				}
				if n == 1 || tc.status == 409 {
					w.WriteHeader(tc.failure)
					return
				}
				send(w, 200, map[string]string{"revision": "3", "id": group})
			}))
			defer server.Close()
			s := &nativeStore{base: server.URL + "/", client: server.Client()}
			w := patchGroup(t, s, group, "?attributes=members", fmt.Sprintf(`{"op":"add","path":"members","value":[{"value":%q}]}`, added))
			if w.Code != tc.status || int(writes.Load()) != tc.attempts || reads.Load() != writes.Load() {
				t.Fatal(w.Body.String(), w.Code, writes.Load(), reads.Load())
			}
			if tc.status == 200 {
				var r Resource
				if json.Unmarshal(w.Body.Bytes(), &r) != nil || !slices.Equal(r.Members, []Member{{added}}) {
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
