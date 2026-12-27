package identity

import "net/http"

func discovery(w http.ResponseWriter, kind, id string) bool {
	switch kind {
	case "ServiceProviderConfig":
		if id != "" {
			return false
		}
		no := map[string]bool{"supported": false}
		send(w, 200, map[string]any{
			"schemas": []string{schema + "ServiceProviderConfig"},
			"patch":   map[string]bool{"supported": true},
			"filter":  map[string]any{"supported": true, "maxResults": 200},
			"bulk":    map[string]any{"supported": false, "maxOperations": 0, "maxPayloadSize": 0},
			"sort":    no, "changePassword": no, "etag": no,
			"authenticationSchemes": []any{map[string]string{"type": "oauthbearertoken", "name": "Bearer", "description": "Directory provisioning bearer"}},
		})
		return true
	case "ResourceTypes", "Schemas":
		var list []any
		for _, name := range []string{"User", "Group"} {
			entity := map[string]any{"id": name, "name": name, "schema": schema + name, "schemas": []string{schema + "ResourceType"}, "endpoint": "/" + name + "s"}
			if kind == "Schemas" {
				attrs := []any{attribute("externalId", "string", true, false), attribute("displayName", "string", name == "Group", false)}
				if name == "Group" {
					members := attribute("members", "complex", false, true)
					members["subAttributes"] = []any{attribute("value", "string", true, false)}
					attrs = append(attrs, members)
				} else {
					attrs = append(attrs, attribute("userName", "string", true, false), attribute("active", "boolean", false, false), attribute("region", "string", false, false))
				}
				entity = map[string]any{"id": schema + name, "name": name, "schemas": []string{schema + "Schema"}, "attributes": attrs}
			}
			if id == entity["id"] {
				send(w, 200, entity)
				return true
			}
			list = append(list, entity)
		}
		if id != "" {
			scimError(w, 404)
		} else {
			sendList(w, list, 1, 2)
		}
		return true
	}
	return false
}
func attribute(name, kind string, required, multi bool) map[string]any {
	mutability := "readWrite"
	if name == "externalId" {
		mutability = "immutable"
	}
	return map[string]any{"name": name, "type": kind, "required": required, "multiValued": multi, "mutability": mutability, "returned": "default", "uniqueness": "none"}
}
