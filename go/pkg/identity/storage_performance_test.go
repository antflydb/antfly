package identity

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"golang.org/x/oauth2"
)

func TestSavedSessionWarmReadsObserveReplacementAndLogout(t *testing.T) {
	s := Session{Issuer: "https://issuer.example", File: filepath.Join(t.TempDir(), "saved")}
	save := func(token string) {
		t.Helper()
		if err := writePrivate(s.File, savedLogin{s.Issuer, oauth2.Token{AccessToken: token, RefreshToken: "refresh", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)}}); err != nil {
			t.Fatal(err)
		}
	}
	save("first")
	lock := flock.New(s.File + ".lock")
	if err := lock.Lock(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if token, err := s.Token(ctx); err != nil || token != "first" {
		_ = lock.Unlock()
		t.Fatal("fresh cold read waited for writer", err)
	}
	var readers sync.WaitGroup
	for range 32 {
		readers.Go(func() {
			if token, err := s.Token(ctx); err != nil || token != "first" {
				t.Error("warm read waited for writer", err)
			}
		})
	}
	readers.Wait()
	save("other")
	if err := lock.Unlock(); err != nil {
		t.Fatal(err)
	}
	if token, err := s.Token(t.Context()); err != nil || token != "other" {
		t.Fatal("replacement", err)
	}
	if err := os.Remove(s.File); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Token(t.Context()); !errors.Is(err, ErrNoSession) {
		t.Fatal("logout", err)
	}
}

func TestNativeGroupPageByteLimitAndMemberProjection(t *testing.T) {
	members := make([]string, 2500)
	for i := range members {
		members[i] = fmt.Sprintf("%032x", i)
	}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		n, _ := strconv.Atoi(q.Get("limit"))
		offset, _ := strconv.Atoi(q.Get("offset"))
		groups := make([]nativeResource, n)
		for i := range groups {
			groups[i] = nativeResource{ID: fmt.Sprintf("%032x", offset+i+1), ExternalID: fmt.Sprint(offset + i), DisplayName: "Group"}
			if q.Get("members") != "false" {
				groups[i].Members = members
			}
		}
		_ = json.NewEncoder(w).Encode(nativePage{Items: groups, Total: 101, Revision: "1"})
	}))
	defer stub.Close()
	store := &nativeStore{base: stub.URL + "/", client: stub.Client()}
	q := DirectoryQuery{Kind: Groups, Offset: 1, Limit: 100}
	for _, omit := range []bool{false, true} {
		q.OmitMembers = omit
		items, total, err := store.List(t.Context(), q)
		if err != nil || total != 101 || len(items) == 0 || items[0].External != "1" {
			t.Fatal("first page", len(items), total, err)
		}
		if omit {
			if len(items) != 100 || len(items[0].Members) != 0 {
				t.Fatal("unnecessary membership retrieval")
			}
		} else {
			if len(items) != 50 || len(items[0].Members) != 2500 {
				t.Fatal("missing members", len(items))
			}
			next := q
			next.Offset += len(items)
			next.Limit -= len(items)
			items, total, err = store.List(t.Context(), next)
			if err != nil || total != 101 || len(items) != 50 || items[0].External != "51" {
				t.Fatal("continuation", len(items), total, err)
			}
		}
	}
}

func TestExactSCIMFilter(t *testing.T) {
	for filter, want := range map[string]string{
		`externalId eq "dept  A"`:       "dept  A",
		`externalId eq "a\t\u0020b\/c"`: "a\t b/c",
		" externalId\tEQ   bare  ":      "bare",
	} {
		attr, got, ok, err := EqualityFilter(filter)
		if err != nil || !ok || attr != "externalId" || got != want {
			t.Errorf("filter %q = %q, %v", filter, got, err)
		}
	}
	for _, bad := range []string{`externalId eq "abc" or other`, `externalId eq "\x41"`, "externalId eq"} {
		if _, _, _, err := EqualityFilter(bad); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestOrderedMemberPatch(t *testing.T) {
	r := Resource{Members: []Member{{"a"}, {"b"}}}
	for _, step := range []struct {
		op   string
		want []Member
	}{
		{"add", []Member{{"a"}, {"b"}, {"c"}}},
		{"remove", []Member{{"a"}}},
		{"replace", []Member{{"c"}, {"b"}}},
	} {
		delta, reset, err := membershipDelta([]operation{{step.op, "members", json.RawMessage(`[{"value":"c"},{"value":"b"},{"value":"c"}]`)}})
		if err != nil {
			t.Fatal(err)
		}
		if reset {
			r.Members = nil
		}
		delta.applyTo(&r)
		if !slices.Equal(r.Members, step.want) {
			t.Errorf("%s: %v", step.op, r.Members)
		}
	}
}
func BenchmarkMemberReplacement(b *testing.B) {
	for _, n := range []int{2000, 4000, 8000} {
		members := make([]Member, n)
		for i := range members {
			members[i].Value = fmt.Sprintf("%032x", i)
		}
		data, _ := json.Marshal(members)
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			var r Resource
			for b.Loop() {
				d, reset, err := membershipDelta([]operation{{"replace", "members", data}})
				d.applyTo(&r)
				if err != nil || !reset || len(r.Members) != n {
					b.Fatal("bad replacement")
				}
			}
		})
	}
}

func TestStaleLoginRotation(t *testing.T) {
	var refreshes, writes atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			i := refreshes.Add(1)
			if r.PostFormValue("refresh_token") != fmt.Sprint(i-1) {
				t.Error("wrong generation")
			}
			w.Header().Set("Content-Type", "application/json")
			send(w, 200, map[string]any{"access_token": "a" + fmt.Sprint(i), "refresh_token": fmt.Sprint(i), "expires_in": 300, "token_type": "Bearer"})
			return
		}
		if r.Method == "POST" {
			writes.Add(1)
		}
		if r.Header.Get("Authorization") == "Bearer a1" && r.Method == "GET" {
			w.WriteHeader(200)
			return
		}
		w.Header().Set("X-Antfly-Auth-Error", "stale_authorization")
		send(w, 401, map[string]string{"code": "stale_authorization"})
	}))
	defer server.Close()
	// A combined gateway may share a single pooled connection with the
	// issuer. The rejection body must release that connection before refresh.
	base := server.Client().Transport.(*http.Transport).Clone()
	base.MaxConnsPerHost = 1
	defer base.CloseIdleConnections()
	s := Session{Issuer: server.URL, Transport: base, File: filepath.Join(t.TempDir(), "saved")}
	if err := writePrivate(s.File, savedLogin{s.Issuer, oauth2.Token{AccessToken: "a0", RefreshToken: "0", TokenType: "Bearer", Expiry: time.Now().Add(Lifetime)}}); err != nil {
		t.Fatal(err)
	}
	transport, err := s.DatabaseTransport(server.URL, s.Transport)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			resp, err := client.Get(server.URL + "/me")
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Error("read did not recover")
			}
		})
	}
	wg.Wait()
	if next, err := s.Refresh(t.Context(), "a0"); err != nil || next != "a1" || refreshes.Load() != 1 {
		t.Fatal("late rejection rotated new login", err)
	}
	resp, err := client.Post(server.URL+"/sql", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var failure struct{ Code string }
	if err := json.NewDecoder(resp.Body).Decode(&failure); err != nil || failure.Code != "stale_authorization" {
		t.Fatalf("lost original write rejection: %v %q", err, failure.Code)
	}
	if resp.StatusCode != 401 || writes.Load() != 1 || refreshes.Load() != 2 {
		t.Fatal("wrong write/recovery count")
	}
	if _, token, _, err := s.DatabaseCredential(t.Context()); err != nil || token != "a2" {
		t.Fatal("stale cache", err)
	}
}

func TestStaleLoginLargeRejection(t *testing.T) {
	const origin = "https://db.example"
	s := Session{Issuer: origin, File: filepath.Join(t.TempDir(), "saved")}
	if err := writePrivate(s.File, savedLogin{origin, oauth2.Token{AccessToken: "a0", RefreshToken: "r0", TokenType: "Bearer", Expiry: time.Now().Add(Lifetime)}}); err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("upstream diagnostic", 4096)
	var calls atomic.Int32
	s.Transport = deadlineProbe(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{
			StatusCode:    http.StatusUnauthorized,
			Header:        http.Header{"X-Antfly-Auth-Error": {"stale_authorization"}},
			ContentLength: -1, Body: io.NopCloser(strings.NewReader(body)),
		}, nil
	})
	transport, err := s.DatabaseTransport(origin, s.Transport)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Transport: transport}).Get(origin + "/me")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil || string(got) != body || resp.StatusCode != 401 || calls.Load() != 1 {
		t.Fatalf("unexpected response: %d bytes, %d calls, %v", len(got), calls.Load(), err)
	}
}

func TestNativeMembershipPatchIsBounded(t *testing.T) {
	group := strings.Repeat("a", 32)
	member := strings.Repeat("b", 32)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			if r.URL.Query().Get("members") != "false" {
				t.Error("downloaded the entire roster")
			}
			_ = json.NewEncoder(w).Encode(nativePage{Revision: "19", Total: 1, Items: []nativeResource{{ID: group, ExternalID: "all", DisplayName: "all"}}})
			return
		}
		var req struct {
			Revision string `json:"resource_revision"`
			Change   struct {
				Op, ID               string
				Add, Remove, Members []string
			}
		}
		if r.ContentLength > 512 || json.NewDecoder(r.Body).Decode(&req) != nil || req.Revision != "19" || req.Change.Op != "patch_members" || req.Change.ID != group || !slices.Equal(req.Change.Add, []string{member}) || len(req.Change.Remove) != 0 || req.Change.Members != nil {
			t.Error("expected a single delta")
		}
		if calls.Add(1) > 1 {
			w.WriteHeader(413)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"revision": "20", "id": group})
	}))
	defer server.Close()
	store := &nativeStore{client: server.Client(), base: server.URL + "/"}
	h := scimHandler{store: store, token: sha256.Sum256([]byte("fixture")), audit: slog.Default()}
	for _, status := range []int{204, 413} {
		body := fmt.Sprintf(`{"Operations":[{"op":"remove","path":"members","value":[{"value":"%s"}]},{"op":"add","path":"members","value":[{"value":"%s"}]}]}`, member, member)
		req := httptest.NewRequest("PATCH", "/scim/v2/Groups/"+group, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer fixture")
		out := httptest.NewRecorder()
		h.ServeHTTP(out, req)
		if out.Code != status {
			t.Fatalf("SCIM status %d, expected %d", out.Code, status)
		}
	}
}

func TestSCIMGroupProjection(t *testing.T) {
	group := strings.Repeat("a", 32)
	a, b, c := strings.Repeat("b", 32), strings.Repeat("c", 32), strings.Repeat("d", 32)
	const rename = `{"Operations":[{"op":"replace","path":"displayName","value":"Updated"}]}`
	edit := fmt.Sprintf(`{"Operations":[{"op":"remove","path":"members","value":[{"value":%q}]},{"op":"add","path":"members","value":[{"value":%q},{"value":%q}]}]}`, a, b, c)
	for _, tc := range []struct {
		query, body           string
		status, reads, writes int
		display               string
		members               []Member
	}{
		{"attributes=displayName", rename, 200, 0, 1, "Updated", nil},
		{"attributes=displayName", edit, 200, 0, 1, "Old", nil},
		{"attributes=members", edit, 200, 0, 1, "", []Member{{b}, {c}}},
		{"attributes=members.value", edit, 200, 0, 1, "", []Member{{b}, {c}}},
		{"attributes=members", `{"Operations":[{"op":"remove","path":"members"}]}`, 200, 0, 1, "", nil},
		{"attributes=members&excludedAttributes=externalId", edit, 400, 0, 0, "", nil},
		{"excludedAttributes=members", edit, 204, 0, 1, "", nil},
	} {
		t.Run(tc.query, func(t *testing.T) {
			var reads, writes atomic.Int32
			d := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					row := nativeResource{ID: group, ExternalID: "foo", DisplayName: "Old"}
					if r.URL.Query().Get("members") != "false" {
						if int(reads.Add(1)) > tc.reads || writes.Load() != 0 {
							w.WriteHeader(413)
							return
						}
						row.Members = []string{a, b}
					}
					send(w, 200, nativePage{Revision: "9", Total: 1, Items: []nativeResource{row}})
					return
				}
				writes.Add(1)
				var req struct {
					Change struct {
						ReturnGroup bool `json:"return_group"`
					}
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Change.ReturnGroup != (tc.members != nil) {
					t.Error("wrong projection", err)
				}
				result := provisionResult{ID: group, Revision: "10"}
				if req.Change.ReturnGroup {
					result.Group = &nativeResource{ID: group, ExternalID: "foo", DisplayName: "Old", Members: []string{b, c}}
				}
				send(w, 200, result)
			}))
			defer d.Close()
			h := scimHandler{store: &nativeStore{base: d.URL + "/", client: d.Client()}, token: sha256.Sum256([]byte("fixture")), audit: slog.Default()}
			req := httptest.NewRequest("PATCH", "/scim/v2/Groups/"+group+"?"+tc.query, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer fixture")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.status || int(reads.Load()) != tc.reads || int(writes.Load()) != tc.writes {
				t.Fatal(rec.Code, reads.Load(), writes.Load(), rec.Body.String())
			}
			if tc.status == 200 {
				var out Resource
				if json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Display != tc.display || out.External != "" || out.ID != group || !slices.Equal(out.Members, tc.members) {
					t.Fatal(rec.Body.String())
				}
			}
		})
	}
}

func TestFileDirectoryPageWork(t *testing.T) {
	d := &Directory{file: filepath.Join(t.TempDir(), "directory"), data: records{Groups: make(map[string]Resource)}}
	const n = 4096
	for i := range n {
		id := fmt.Sprintf("%05d", i)
		d.data.Groups[id] = Resource{ID: id, External: id, Display: strconv.Itoa(i % 2), Members: []Member{{Value: "member"}}}
	}
	ctx := t.Context()
	for _, tc := range []struct {
		q     DirectoryQuery
		total int
		first string
	}{
		{DirectoryQuery{Kind: Groups, Limit: 0}, n, ""},
		{DirectoryQuery{Kind: Groups, Limit: 1, Offset: n - 1, OmitMembers: true}, n, "04095"},
		{DirectoryQuery{Kind: Groups, Field: "displayname", Value: "0", Limit: 1, Offset: n/2 - 1, OmitMembers: true}, n / 2, "04094"},
		{DirectoryQuery{Kind: Groups, Field: "id", Value: "00001", Limit: 1, OmitMembers: true}, 1, "00001"},
	} {
		allocs := testing.AllocsPerRun(4, func() {
			page, total, err := d.List(ctx, tc.q)
			if err != nil || total != tc.total || len(page) != tc.q.Limit || (len(page) > 0 && (page[0].ID != tc.first || page[0].Members != nil)) {
				t.Fatalf("query %+v got page %+v, total %d, err %v", tc.q, page, total, err)
			}
		})
		if allocs > 3 {
			t.Errorf("one page allocated %.0f times after warmup for %+v", allocs, tc.q)
		}
	}
	// A deletion followed by an insert restores the count but changes the
	// ordered keys. The page must also remain detached from the directory.
	if _, err := d.Apply(ctx, DirectoryChange{Kind: Groups, ID: "00000", Remove: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Apply(ctx, DirectoryChange{Kind: Groups, Resource: Resource{External: "extra", Display: "extra"}}); err != nil {
		t.Fatal(err)
	}
	page, total, err := d.List(ctx, DirectoryQuery{Kind: Groups, Limit: 2})
	if err != nil || total != n || len(page) != 2 || page[0].ID == "" || page[0].ID == "00000" {
		t.Fatalf("stale page: %+v, %d, %v", page, total, err)
	}
	for _, item := range page {
		if len(item.Members) > 0 {
			item.Members[0].Value = "changed"
			stored, _, err := d.Read(ctx, Groups, item.ID)
			if err != nil || stored.Members[0].Value != "member" {
				t.Fatalf("page was not detached: %v", err)
			}
		}
	}
}

func TestFileDirectoryPageBudget(t *testing.T) {
	// Copying every roster or profile on a page can multiply the size of
	// a single accepted resource by the 200-entry query limit.
	large := make([]Member, 100_000)
	d := &Directory{data: records{Groups: map[string]Resource{
		"a": {ID: "a", Display: "set", Members: large},
		"b": {ID: "b", Display: "set", Members: large},
		"c": {ID: "c", Display: "set"},
	}}}
	check := func(q DirectoryQuery, ids ...string) {
		t.Helper()
		items, total, err := d.List(t.Context(), q)
		if err != nil || total != 3 || len(items) != len(ids) {
			t.Fatalf("%+v returned %d of %d, expected %d of 3: %v", q, len(items), total, len(ids), err)
		}
		for i, id := range ids {
			if items[i].ID != id || (!q.OmitMembers && len(items[i].Members) != len(d.data.Groups[id].Members)) {
				t.Fatalf("resource %s was skipped or truncated", id)
			}
		}
	}
	for _, field := range []string{"", "displayname"} {
		q := DirectoryQuery{Kind: Groups, Field: field, Value: "set", Limit: 200}
		check(q, "a")
		q.Offset = 1
		check(q, "b", "c")
		q.Offset, q.OmitMembers = 0, true
		check(q, "a", "b", "c")
	}
	big := strings.Repeat("x", 9<<20)
	d.data.Groups["a"] = Resource{ID: "a", External: big}
	check(DirectoryQuery{Kind: Groups, Limit: 3}, "a")
}
