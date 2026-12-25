package identity

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// NativeConfig uses a TLS origin routed to the metadata leader. Supply the
// secrets from a secret store, independently of the SCIM and signing keys.
type NativeConfig struct {
	Origin, Directory           string
	ServiceToken, EncryptionKey string `json:"-"`
}

type nativeStore struct {
	client                                 *http.Client
	base, token, directory, realm, binding string
	aead                                   cipher.AEAD
	stop                                   context.CancelFunc
	done                                   chan struct{}
	cleanup                                chan struct{}
}

func nativeID(s string) bool {
	return len(s) == 32 && strings.Trim(s, "0123456789abcdef") == ""
}

func (cfg NativeConfig) Open(ctx context.Context, scope StorageScope) (Storage, error) {
	return cfg.open(ctx, scope, http.DefaultTransport)
}

func (cfg NativeConfig) open(ctx context.Context, scope StorageScope, transport http.RoundTripper) (*nativeStore, error) {
	key, err := hex.DecodeString(cfg.EncryptionKey)
	if err != nil || len(key) != 32 || !validHTTPS(cfg.Origin, true) || !nativeID(cfg.Directory) ||
		len(cfg.ServiceToken) < 32 || strings.ContainsAny(cfg.ServiceToken, " \r\n\t") || cfg.ServiceToken == cfg.EncryptionKey ||
		scope.Issuer == "" || scope.Audience == "" || scope.Realm == "" {
		return nil, ErrInvalid
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrInvalid
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, ErrInvalid
	}
	s := &nativeStore{
		client: &http.Client{Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		base: cfg.Origin + "/identity/v1/directories/" + cfg.Directory + "/", token: cfg.ServiceToken,
		directory: cfg.Directory, realm: scope.Realm, binding: scope.binding(), aead: aead,
	}
	// Verify the binding before advertising readiness. Initialize it once,
	// including when replicas race to open an empty directory.
	if err := s.initialize(ctx); err != nil {
		return nil, err
	}
	gcCtx, cancel := context.WithCancel(context.Background())
	s.stop, s.done = cancel, make(chan struct{})
	s.cleanup = make(chan struct{}, 1)
	go s.collect(gcCtx)
	return s, nil
}

func (s *nativeStore) Close() error {
	s.stop()
	<-s.done
	return nil
}

var errCatalogContention = fmt.Errorf("%w: native transaction precondition changed", ErrUnavailable)
var errNativePageSize = fmt.Errorf("%w: oversized native page", ErrUnavailable)

const nativeRequestTimeout = 8 * time.Second

func (s *nativeStore) call(ctx context.Context, method, path string, input, output any) error {
	// Provisioning sets a single deadline around all definite CAS retries.
	if path != "provision" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, nativeRequestTimeout)
		defer cancel()
	}
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return ErrInvalid
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, body)
	if err != nil {
		return ErrUnavailable
	}
	// No transparent replay on an ambiguous write, including PUT.
	req.GetBody = nil
	req.Header.Set("Authorization", "Bearer "+s.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := s.client.Do(req)
	if err != nil {
		return ErrUnavailable
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 200:
	case 404:
		return ErrNotFound
	case 409:
		if path == "provision" {
			var failure struct{ Code string }
			data, err := io.ReadAll(io.LimitReader(res.Body, 1024))
			if err == nil && len(data) < 1024 && json.Unmarshal(data, &failure) == nil && failure.Code == "catalog_contention" {
				return errCatalogContention
			}
		}
		return ErrConflict
	case 400:
		return ErrInvalid
	case 413:
		return ErrCapacity
	default:
		return ErrUnavailable
	}
	const max = 8 << 20
	data, err := io.ReadAll(io.LimitReader(res.Body, max+1))
	if len(data) > max && method == "GET" && strings.HasPrefix(path, "resources/") {
		return errNativePageSize
	}
	if err != nil || len(data) > max || json.Unmarshal(data, output) != nil {
		return ErrUnavailable
	}
	return nil
}

type external struct {
	Issuer  string `json:"issuer"`
	Subject string `json:"subject"`
}
type nativeResource struct {
	ID          string   `json:"id"`
	Identity    external `json:"identity"`
	ExternalID  string   `json:"external_id"`
	UserName    string   `json:"user_name"`
	DisplayName string   `json:"display_name"`
	Active      *bool    `json:"active"`
	Region      string   `json:"region"`
	Members     []string `json:"members"`
}
type nativePage struct {
	Revision string
	Total    int
	Items    []nativeResource
}

func (s *nativeStore) Lookup(ctx context.Context, subject string) (Identity, uint64, bool) {
	user, generation, err := s.LookupChecked(ctx, subject)
	return user, generation, err == nil
}

func (s *nativeStore) LookupChecked(ctx context.Context, subject string) (Identity, uint64, error) {
	var r struct {
		User       nativeResource
		Groups     []string `json:"group_external_ids"`
		Roles      []string
		Revision   string `json:"authorization_revision"`
		Generation string `json:"credential_generation"`
	}
	who := external{s.realm, subject}
	if subject == "" {
		return Identity{}, 0, ErrInvalidGrant
	}
	err := s.call(ctx, "POST", "resolve", who, &r)
	if err == ErrNotFound {
		return Identity{}, 0, ErrInvalidGrant
	}
	if err != nil || r.User.Identity != who || !nativeID(r.User.ID) || r.User.Active == nil {
		return Identity{}, 0, ErrUnavailable
	}
	if !*r.User.Active {
		return Identity{}, 0, ErrInvalidGrant
	}
	generation, err := strconv.ParseUint(r.Generation, 10, 64)
	revision, revErr := strconv.ParseUint(r.Revision, 10, 64)
	if err != nil || revErr != nil || generation == 0 || revision == 0 {
		return Identity{}, 0, ErrUnavailable
	}
	attrs := map[string]string{}
	if r.User.Region != "" {
		attrs["attr_region"] = r.User.Region
	}
	slices.Sort(r.Groups)
	return Identity{
		Subject: r.User.ID, Groups: r.Groups, Roles: r.Roles, Attributes: attrs,
		Directory: s.directory, AuthorizationRevision: r.Revision, CredentialGeneration: r.Generation,
	}, generation, nil
}

func (s *nativeStore) page(ctx context.Context, q DirectoryQuery, id string) ([]Resource, int, uint64, error) {
	if (q.Kind != Users && q.Kind != Groups) || q.Limit < 0 || q.Limit > 200 || q.Offset < 0 {
		return nil, 0, 0, ErrInvalid
	}
	query := url.Values{"limit": {strconv.Itoa(q.Limit)}, "offset": {strconv.Itoa(q.Offset)}}
	if id != "" {
		query.Set("id", id)
	}
	if q.OmitMembers && q.Kind == Groups {
		query.Set("members", "false")
	}
	if q.Field != "" {
		query.Set("field", q.Field)
		query.Set("value", q.Value)
	}
	var page nativePage
	if err := s.call(ctx, "GET", "resources/"+strings.ToLower(string(q.Kind))+"?"+query.Encode(), nil, &page); err != nil {
		return nil, 0, 0, err
	}
	rev, err := strconv.ParseUint(page.Revision, 10, 64)
	if err != nil || len(page.Items) > q.Limit || page.Total < len(page.Items) {
		return nil, 0, 0, ErrUnavailable
	}
	items := make([]Resource, 0, len(page.Items))
	for _, r := range page.Items {
		if !nativeID(r.ID) || (id != "" && id != r.ID) {
			return nil, 0, 0, ErrUnavailable
		}
		out := Resource{ID: r.ID, Display: r.DisplayName}
		if q.Kind == Users {
			if r.Identity.Issuer != s.realm || r.Active == nil {
				return nil, 0, 0, ErrUnavailable
			}
			out.External, out.Name, out.Region, out.Active = r.Identity.Subject, r.UserName, r.Region, r.Active
		} else {
			out.External = r.ExternalID
			if !q.OmitMembers {
				for _, v := range r.Members {
					out.Members = append(out.Members, Member{v})
				}
			}
		}
		items = append(items, out)
	}
	return items, page.Total, rev, nil
}

func (s *nativeStore) List(ctx context.Context, q DirectoryQuery) ([]Resource, int, error) {
	// Older runtimes only limit the number of records. Retry just an
	// oversized read, preserving the offset and the full result count.
	for {
		page, total, _, err := s.page(ctx, q, "")
		if err != errNativePageSize || q.Limit <= 1 {
			return page, total, err
		}
		q.Limit /= 2
	}
}

func (s *nativeStore) Read(ctx context.Context, k ResourceKind, id string) (Resource, uint64, error) {
	return s.readResource(ctx, k, id, false)
}

func (s *nativeStore) ReadGroupMetadata(ctx context.Context, id string) (Resource, uint64, error) {
	return s.readResource(ctx, Groups, id, true)
}

func (s *nativeStore) readResource(ctx context.Context, k ResourceKind, id string, omit bool) (Resource, uint64, error) {
	if !nativeID(id) {
		return Resource{}, 0, ErrNotFound
	}
	items, _, rev, err := s.page(ctx, DirectoryQuery{Kind: k, Limit: 1, OmitMembers: omit}, id)
	if err != nil {
		return Resource{}, 0, err
	}
	if len(items) != 1 {
		return Resource{}, 0, ErrNotFound
	}
	return items[0], rev, nil
}

func (s *nativeStore) Apply(ctx context.Context, c DirectoryChange) (Resource, error) {
	if !c.Remove && !c.Resource.validFields(c.Kind) {
		return Resource{}, ErrInvalid
	}
	r := c.Resource.clone()
	r.ID = c.ID
	r.Schemas = nil
	rev := c.Revision
	change := map[string]any{}
	if c.ID == "" {
		if rev != 0 || c.Remove {
			return Resource{}, ErrInvalid
		}
	} else {
		if !nativeID(c.ID) {
			return Resource{}, ErrNotFound
		}
		change["id"] = c.ID
		// SCIM passes the detached resource read with this precondition.
		// An ID-only storage caller still needs the previous profile for
		// the result. The native commit checks the original revision either way.
		needProfile := c.Remove && c.Resource.ID != c.ID
		if needProfile || (!c.Remove && c.Kind == Users && r.Active == nil) {
			old, at, err := s.readResource(ctx, c.Kind, c.ID, c.Kind == Groups)
			if err != nil {
				return Resource{}, err
			}
			if rev == 0 || rev > at {
				return Resource{}, ErrConflict
			}
			if c.Remove {
				r = old
			} else {
				r.Active = old.Active
			}
		}
	}
	switch c.Kind {
	case Users:
		if c.Remove {
			change["op"] = "deactivate_user"
			r.Active = new(false)
		} else {
			if r.Active == nil {
				r.Active = new(true)
			}
			change["op"] = "put_user"
			change["identity"] = external{s.realm, r.External}
			change["user_name"], change["display_name"], change["active"], change["region"] = r.Name, r.Display, *r.Active, r.Region
		}
	case Groups:
		if c.Remove {
			change["op"] = "remove_group"
		} else {
			if reservedGroup(r.External) {
				return Resource{}, ErrInvalid
			}
			members := make([]string, len(r.Members))
			for i, m := range r.Members {
				members[i] = m.Value
			}
			change["op"] = "put_group"
			change["external_id"], change["display_name"], change["members"] = r.External, r.Display, members
		}
	default:
		return Resource{}, ErrInvalid
	}
	id, err := s.provision(ctx, r.ID, rev, change)
	if err != nil {
		return Resource{}, err
	}
	r.ID = id
	if (c.Kind == Users && r.Active != nil && !*r.Active) || (c.Kind == Groups && c.ID != "") {
		// Coalesce hints. The durable queue also survives an issuer restart.
		select {
		case s.cleanup <- struct{}{}:
		default:
		}
	}
	return r, nil
}

func (delta MembershipChange) nativePatch(id string) map[string]any {
	change := map[string]any{"op": "patch_members", "id": id}
	if len(delta.Add) > 0 {
		change["add"] = delta.Add
	}
	if len(delta.Remove) > 0 {
		change["remove"] = delta.Remove
	}
	if delta.DisplayName != nil {
		change["display_name"] = *delta.DisplayName
	}
	return change
}

func (s *nativeStore) PatchMembers(ctx context.Context, id string, rev uint64, delta MembershipChange) error {
	if !nativeID(id) || rev == 0 {
		return ErrInvalid
	}
	_, err := s.provision(ctx, id, rev, delta.nativePatch(id))
	return err
}

const rosterTimeout = 25 * time.Second

// Fetch only the group fence. The native transaction projects visible
// members at commit, including retirements since this metadata read.
func (s *nativeStore) PatchMembersAndRead(ctx context.Context, id string, delta MembershipChange) (Resource, error) {
	ctx, cancel := context.WithTimeout(ctx, rosterTimeout)
	defer cancel()
	_, rev, err := s.ReadGroupMetadata(ctx, id)
	if err != nil {
		return Resource{}, err
	}
	change := delta.nativePatch(id)
	change["return_group"] = true
	result, err := s.applyChange(ctx, id, rev, change)
	if err != nil {
		return Resource{}, err
	}
	g := result.Group
	if g == nil || g.ID != id || g.ExternalID == "" || g.DisplayName == "" || g.Members == nil {
		return Resource{}, ErrUnavailable
	}
	out := Resource{ID: id, External: g.ExternalID, Display: g.DisplayName, Members: make([]Member, len(g.Members))}
	for i, uid := range g.Members {
		if !nativeID(uid) {
			return Resource{}, ErrUnavailable
		}
		out.Members[i] = Member{uid}
	}
	return out, nil
}

type provisionResult struct {
	ID, Revision string
	Group        *nativeResource
}

func (s *nativeStore) provision(ctx context.Context, id string, rev uint64, change map[string]any) (string, error) {
	result, err := s.applyChange(ctx, id, rev, change)
	return result.ID, err
}

func (s *nativeStore) applyChange(ctx context.Context, id string, rev uint64, change map[string]any) (provisionResult, error) {
	timeout := nativeRequestTimeout
	switch change["op"] {
	case "put_group", "patch_members":
		// Roster preparation can require multiple Raft commits. Reserve
		// time for the SCIM response within the server's 30s write limit.
		timeout = rosterTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var result provisionResult
	request := map[string]any{
		"operation_id":      digest(RandomID())[:32],
		"resource_revision": strconv.FormatUint(rev, 10),
		"change":            change,
	}
	// Only the replicated store's definite CAS rejection is retryable.
	// Keep the original precondition and operation ID throughout.
	for attempt := 0; ; attempt++ {
		err := s.call(ctx, "POST", "provision", request, &result)
		if err == nil {
			break
		}
		if err != errCatalogContention || attempt >= 5 {
			return provisionResult{}, err
		}
		select {
		case <-ctx.Done():
			return provisionResult{}, ErrUnavailable
		case <-time.After(time.Millisecond + rand.N(time.Millisecond<<(attempt+1))):
		}
	}
	committed, err := strconv.ParseUint(result.Revision, 10, 64)
	if !nativeID(result.ID) || (id != "" && id != result.ID) || err != nil || committed <= rev {
		return provisionResult{}, ErrUnavailable
	}
	return result, nil
}
