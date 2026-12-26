package identity

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise common SCIM client sequences without relying on a hosted tenant.
// Provider certification additionally requires a real directory and IdP.
func scimFixture(t *testing.T) (*Directory, func(string, string, string, int) map[string]any) {
	t.Helper()
	secret := RandomID()
	d, err := OpenDirectory(filepath.Join(t.TempDir(), "state"), "test", secret)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d, func(method, target, body string, status int) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, "/scim/v2/"+target, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/scim+json")
		r.Header.Set("Authorization", "Bearer "+secret)
		w := httptest.NewRecorder()
		d.ServeHTTP(w, r)
		if w.Code != status || w.Header().Get("Content-Type") != "application/scim+json" {
			t.Fatalf("%s %s returned %d", method, target, w.Code)
		}
		var payload map[string]any
		if w.Code != 204 {
			if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
		}
		return payload
	}
}
func TestSCIMDiscoveryAndProvisioning(t *testing.T) {
	d, request := scimFixture(t)
	unauth := httptest.NewRecorder()
	d.ServeHTTP(unauth, httptest.NewRequest("GET", "/scim/v2/Users", nil))
	if unauth.Code != 401 {
		t.Fatal("missing directory credential accepted")
	}
	request("GET", "ServiceProviderConfig", "", 200)
	for _, resource := range []string{"Schemas", "ResourceTypes"} {
		doc := request("GET", resource, "", 200)
		for _, v := range doc["Resources"].([]any) {
			id := v.(map[string]any)["id"].(string)
			if request("GET", resource+"/"+id, "", 200)["id"] != id {
				t.Fatal("invalid schema reference")
			}
		}
	}
	query := "Users?filter=" + url.QueryEscape(`userName eq "a@example.org"`)
	if request("GET", query, "", 200)["totalResults"] != float64(0) {
		t.Fatal("unexpected user")
	}
	a := request("POST", "Users", `{"schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"a@example.org","externalId":"upstream-id","active":true,"displayName":"Alice"}`, 201)
	id := a["id"].(string)
	request("POST", "Users", `{"userName":"b@example.org","externalId":"another-id","active":true}`, 201)
	if request("GET", query, "", 200)["totalResults"] != float64(1) {
		t.Fatal("expected exactly one resource")
	}
	var previous string
	for _, offset := range []string{"1", "2"} {
		page := request("GET", "Users?startIndex="+offset+"&count=1", "", 200)
		if page["itemsPerPage"] != float64(1) || page["totalResults"] != float64(2) {
			t.Fatal("invalid page")
		}
		current := page["Resources"].([]any)[0].(map[string]any)["id"].(string)
		if current == previous {
			t.Fatal("repeated page")
		}
		previous = current
	}
	request("PUT", "Users/"+id, `{"externalId":"another-id","userName":"a@example.org"}`, 409)
	group := request("POST", "Groups", `{"displayName":"Engineering","externalId":"engineering"}`, 201)
	path := "Groups/" + group["id"].(string)
	patch := `{"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],"Operations":[{"op":"Add","path":"members","value":[{"value":"` + id + `"}]}]}`
	for range 2 {
		request("PATCH", path, patch, 200)
	}
	if len(request("GET", path, "", 200)["members"].([]any)) != 1 {
		t.Fatal("duplicate group member")
	}
	request("PATCH", "Users/"+id, `{"Operations":[{"op":"Replace","path":"active","value":"False"}]}`, 200)
	request("PATCH", "Users/"+id, `{"Operations":[{"op":"Replace","path":"active","value":"false"}]}`, 200)
	if _, _, ok := d.Lookup(t.Context(), "upstream-id"); ok {
		t.Fatal("inactive account resolved")
	}
	if members := request("GET", path, "", 200)["members"]; members != nil {
		t.Fatal("removed member visible")
	}
	request("DELETE", path, "", 204)
	request("GET", path, "", 404)
}

// These are synthetic request sequences with explicit immutable ID mappings.
func TestProviderProvisioning(t *testing.T) {
	for _, provider := range []string{"okta", "entra"} {
		t.Run(provider, func(t *testing.T) {
			d, request := scimFixture(t)
			data, err := os.ReadFile(filepath.Join("testdata", provider+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var sequence struct {
				User, Group, Add, Remove, Deactivate json.RawMessage
				Method                               string
			}
			if err := json.Unmarshal(data, &sequence); err != nil {
				t.Fatal(err)
			}
			u := request("POST", "Users", string(sequence.User), 201)
			id, subject := u["id"].(string), u["externalId"].(string)
			query := "Users?filter=" + url.QueryEscape(`userName eq "alice@example.org"`) + "&startIndex=1&count=100"
			if request("GET", query, "", 200)["totalResults"] != float64(1) {
				t.Fatal("lookup")
			}
			g := request("POST", "Groups", string(sequence.Group), 201)
			group := "Groups/" + g["id"].(string)
			apply := func(body json.RawMessage) {
				request("PATCH", group, strings.ReplaceAll(string(body), "$id", id), 200)
			}
			check := func(count int) {
				identity, _, ok := d.Lookup(t.Context(), subject)
				if !ok || len(identity.Groups) != count {
					t.Fatal("unexpected group roster")
				}
			}
			apply(sequence.Add)
			apply(sequence.Add)
			check(1)
			apply(sequence.Remove)
			check(0)
			apply(sequence.Add)
			check(1)
			request(sequence.Method, "Users/"+id, string(sequence.Deactivate), 200)
			if _, _, ok := d.Lookup(t.Context(), subject); ok {
				t.Fatal("deactivated account")
			}
			request("PUT", "Users/"+id, string(sequence.User), 200)
			check(0)
		})
	}
}

func TestSCIMGroupRejectsUserAttributes(t *testing.T) {
	_, request := scimFixture(t)
	const group = `"displayName":"Readers","externalId":"eng"`
	created := request("POST", "Groups", "{"+group+"}", 201)
	path := "Groups/" + created["id"].(string)
	for _, field := range []string{`"userName":"sam"`, `"region":"west"`, `"active":true`} {
		request("PUT", path, "{"+group+","+field+"}", 400)
	}
	// The native group directory has no userName index or attribute.
	query := "Groups?filter=" + url.QueryEscape(`userName eq ""`)
	if got := request("GET", query, "", 200)["totalResults"]; got != float64(0) {
		t.Errorf("userName selected %v groups", got)
	}
}
