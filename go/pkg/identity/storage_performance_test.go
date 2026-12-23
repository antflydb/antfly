package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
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
		if !apply(&r, true, operation{step.op, "members", json.RawMessage(`[{"value":"c"},{"value":"b"},{"value":"c"}]`)}) || !slices.Equal(r.Members, step.want) {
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
				if !apply(&r, true, operation{"replace", "members", data}) || len(r.Members) != n {
					b.Fatal("bad replacement")
				}
			}
		})
	}
}
