package identity

import (
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSCIMRequiresOneDocument(t *testing.T) {
	store := testStore(t)
	user, err := store.Apply(t.Context(), DirectoryChange{Kind: Users, Resource: Resource{External: "u", Name: "alice"}})
	if err != nil {
		t.Fatal(err)
	}
	group, err := store.Apply(t.Context(), DirectoryChange{Kind: Groups, Resource: Resource{External: "eng", Display: "Team", Members: []Member{{user.ID}}}})
	if err != nil {
		t.Fatal(err)
	}
	_, revision, err := store.Read(t.Context(), Groups, group.ID)
	if err != nil {
		t.Fatal(err)
	}
	h := scimHandler{store: store, token: sha256.Sum256([]byte("fixture")), audit: slog.Default()}
	sendRequest := func(method, path, body string) int {
		req := httptest.NewRequest(method, "/scim/v2/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	for _, tc := range []struct{ method, path, body string }{
		{"POST", "Users", `{"externalId":"new","userName":"bob"}`},
		{"PUT", "Groups/" + group.ID, `{"externalId":"eng","displayName":"New"}`},
		{"PATCH", "Groups/" + group.ID, `{"Operations":[{"op":"replace","path":"members","value":[]}]}`},
	} {
		for _, suffix := range []string{`{"Operations":[`, "{}", "null", "garbage"} {
			if got := sendRequest(tc.method, tc.path, tc.body+"\n"+suffix); got != 400 {
				t.Fatalf("%s trailing %q returned %d", tc.method, suffix, got)
			}
		}
		if got := sendRequest(tc.method, tc.path, tc.body+strings.Repeat(" ", 2<<20)); got != 413 {
			t.Fatalf("%s oversized body returned %d", tc.method, got)
		}
	}
	after, rev, err := store.Read(t.Context(), Groups, group.ID)
	if err != nil || rev != revision || !slices.Equal(group.Members, after.Members) {
		t.Fatal(after, rev, err)
	}
	if got := sendRequest("POST", "Users", `{"externalId":"new","userName":"bob"}`+" \n\t"); got != 201 {
		t.Fatal(got)
	}
}

func TestDirectoryCapacityKeepsCommittedSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("encodes a full 64 MiB directory snapshot")
	}
	token := RandomID()
	path := filepath.Join(t.TempDir(), "directory")
	d, err := OpenDirectory(path, "saml:test", token)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	// Share an immutable display string to exercise the real encoded byte
	// limit without creating a large fixture for every entry.
	large := strings.Repeat("x", 1<<20)
	initial := d.data
	initial.Revision = 1
	for i := range 63 {
		id := fmt.Sprintf("%032x", i)
		initial.Users[id] = Resource{ID: id, External: id, Name: id, Display: large, Active: new(true)}
	}
	if err := d.commit(initial); err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/scim/v2/Users", strings.NewReader(`{"externalId":"more","userName":"bob","displayName":"`+large+`"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	d.ServeHTTP(w, req)
	if w.Code != 413 {
		t.Fatal(w.Code)
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(original, after) {
		t.Fatal("committed file replaced", err)
	}
	if _, rev, err := d.Read(t.Context(), Users, fmt.Sprintf("%032x", 0)); err != nil || rev != 1 {
		t.Fatal(rev, err)
	}
	if _, err := d.Apply(t.Context(), DirectoryChange{Kind: Users, Resource: Resource{External: "more", Name: "bob"}}); err != nil {
		t.Fatal(err)
	}
}
