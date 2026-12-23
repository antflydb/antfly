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
