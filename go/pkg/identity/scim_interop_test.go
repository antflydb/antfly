package identity

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise common SCIM client sequences without relying on a hosted tenant.
// Provider certification additionally requires a real directory and IdP.
func TestSCIMDiscoveryAndProvisioning(t *testing.T) {
	secret := RandomID()
	d, err := OpenDirectory(filepath.Join(t.TempDir(), "state"), "test", secret)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	request := func(method, target, body string, status int) map[string]any {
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
