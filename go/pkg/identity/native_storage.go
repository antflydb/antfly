package identity

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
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
		client: &http.Client{Transport: transport, Timeout: 8 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		base: cfg.Origin + "/identity/v1/directories/" + cfg.Directory + "/", token: cfg.ServiceToken,
		directory: cfg.Directory, realm: scope.Realm, binding: scope.binding(), aead: aead,
	}
	// Verify the binding before advertising readiness. Initialize it once,
	// including when replicas race to open an empty directory.
	if err := s.transact(ctx, func(*localCredentials) error { return nil }); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *nativeStore) Close() error { return nil } // Transport is shared.

func (s *nativeStore) call(ctx context.Context, method, path string, input, output any) error {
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
		return ErrConflict
	case 400:
		return ErrInvalid
	default:
		return ErrUnavailable
	}
	const max = 8 << 20
	data, err := io.ReadAll(io.LimitReader(res.Body, max+1))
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
	var r struct {
		User       nativeResource
		Groups     []string `json:"group_external_ids"`
		Roles      []string
		Revision   string `json:"authorization_revision"`
		Generation string `json:"credential_generation"`
	}
	who := external{s.realm, subject}
	if subject == "" || s.call(ctx, "POST", "resolve", who, &r) != nil ||
		r.User.Identity != who || !nativeID(r.User.ID) || r.User.Active == nil || !*r.User.Active {
		return Identity{}, 0, false
	}
	generation, err := strconv.ParseUint(r.Generation, 10, 64)
	revision, revErr := strconv.ParseUint(r.Revision, 10, 64)
	if err != nil || revErr != nil || generation == 0 || revision == 0 {
		return Identity{}, 0, false
	}
	attrs := map[string]string{}
	if r.User.Region != "" {
		attrs["attr_region"] = r.User.Region
	}
	slices.Sort(r.Groups)
	return Identity{
		Subject: r.User.ID, Groups: r.Groups, Roles: r.Roles, Attributes: attrs,
		Directory: s.directory, AuthorizationRevision: r.Revision, CredentialGeneration: r.Generation,
	}, generation, true
}

func (s *nativeStore) page(ctx context.Context, q DirectoryQuery, id string) ([]Resource, int, uint64, error) {
	if (q.Kind != Users && q.Kind != Groups) || q.Limit < 0 || q.Limit > 200 || q.Offset < 0 {
		return nil, 0, 0, ErrInvalid
	}
	query := url.Values{"limit": {strconv.Itoa(q.Limit)}, "offset": {strconv.Itoa(q.Offset)}}
	if id != "" {
		query.Set("id", id)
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
			for _, v := range r.Members {
				out.Members = append(out.Members, Member{v})
			}
		}
		items = append(items, out)
	}
	return items, page.Total, rev, nil
}

func (s *nativeStore) List(ctx context.Context, q DirectoryQuery) ([]Resource, int, error) {
	page, total, _, err := s.page(ctx, q, "")
	return page, total, err
}

func (s *nativeStore) Read(ctx context.Context, k ResourceKind, id string) (Resource, uint64, error) {
	if !nativeID(id) {
		return Resource{}, 0, ErrNotFound
	}
	items, _, rev, err := s.page(ctx, DirectoryQuery{Kind: k, Limit: 1}, id)
	if err != nil {
		return Resource{}, 0, err
	}
	if len(items) != 1 {
		return Resource{}, 0, ErrNotFound
	}
	return items[0], rev, nil
}

func (s *nativeStore) Apply(ctx context.Context, c DirectoryChange) (Resource, error) {
	r := c.Resource.clone()
	r.ID = c.ID
	r.Schemas = nil
	rev := c.Revision
	change := map[string]any{}
	if c.ID == "" {
		if rev != 0 || c.Remove {
			return Resource{}, ErrInvalid
		}
		_, _, current, err := s.page(ctx, DirectoryQuery{Kind: c.Kind}, "")
		if err != nil {
			return Resource{}, err
		}
		rev = current
	} else {
		if !nativeID(c.ID) {
			return Resource{}, ErrNotFound
		}
		change["id"] = c.ID
		if c.Remove || (c.Kind == Users && r.Active == nil) {
			old, at, err := s.Read(ctx, c.Kind, c.ID)
			if err != nil {
				return Resource{}, err
			}
			if rev != at {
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
			if len(r.Members) > 0 {
				return Resource{}, ErrInvalid
			}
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
			if r.Active != nil || reservedGroup(r.External) {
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
	var result struct{ ID, Revision string }
	err := s.call(ctx, "POST", "provision", map[string]any{
		"operation_id":      digest(RandomID())[:32],
		"expected_revision": strconv.FormatUint(rev, 10),
		"change":            change,
	}, &result)
	if err != nil {
		return Resource{}, err
	}
	if !nativeID(result.ID) || (r.ID != "" && r.ID != result.ID) || result.Revision != strconv.FormatUint(rev+1, 10) {
		return Resource{}, ErrUnavailable
	}
	r.ID = result.ID
	return r, nil
}

// The encrypted envelope is independent of the directory. Pending browser
// material, spent refresh grants and one-time assertions move together. The
// revision is authenticated, so copying an old ciphertext to a new revision
// or a different directory fails closed.
type sealedLedger struct {
	Grants  ledger
	Devices map[string]*Device
}

func (s *nativeStore) aad(rev string) []byte {
	return []byte("antfly-identity-v1/" + s.directory + "/" + s.binding + "/" + rev)
}

func (s *nativeStore) transact(ctx context.Context, transition func(*localCredentials) error) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for attempt := 0; attempt < 12; attempt++ {
		var snapshot struct{ Revision, Sealed string }
		if s.call(ctx, "GET", "credentials", nil, &snapshot) != nil {
			return ErrUnavailable
		}
		rev, err := strconv.ParseUint(snapshot.Revision, 10, 64)
		if err != nil || rev == ^uint64(0) {
			return ErrUnavailable
		}
		state := sealedLedger{ledger{s.binding, map[string]time.Time{}, map[string]refreshRecord{}}, map[string]*Device{}}
		var before []byte
		if rev > 0 {
			ciphertext, err := base64.RawURLEncoding.DecodeString(snapshot.Sealed)
			if err != nil {
				return ErrUnavailable
			}
			before, err = s.aead.Open(nil, nil, ciphertext, s.aad(snapshot.Revision))
			if err != nil || json.Unmarshal(before, &state) != nil || state.Grants.Binding != s.binding ||
				state.Devices == nil || state.Grants.Refresh == nil || state.Grants.Replays == nil ||
				len(state.Devices) > 1024 || len(state.Grants.Replays)+len(state.Grants.Refresh) > maxRecords {
				return ErrUnavailable
			}
		} else if snapshot.Sealed != "" {
			return ErrUnavailable
		}
		local := localCredentials{&grantStore{data: state.Grants, staged: true}, &memorySessions{items: state.Devices}}
		outcome := transition(&local)
		if errors.Is(outcome, ErrUnavailable) {
			return ErrUnavailable
		}
		state.Grants = local.grantStore.data
		after, err := json.Marshal(state)
		if err != nil {
			return ErrUnavailable
		}
		if bytes.Equal(before, after) {
			return outcome
		}
		next := strconv.FormatUint(rev+1, 10)
		sealed := base64.RawURLEncoding.EncodeToString(s.aead.Seal(nil, nil, after, s.aad(next)))
		var result struct{ Revision string }
		err = s.call(ctx, "PUT", "credentials", map[string]string{"expected_revision": snapshot.Revision, "sealed": sealed}, &result)
		if errors.Is(err, ErrConflict) {
			select {
			case <-ctx.Done():
				return ErrUnavailable
			case <-time.After(time.Millisecond << min(attempt, 6)):
				continue
			}
		}
		if err != nil || result.Revision != next {
			return ErrUnavailable
		}
		return outcome
	}
	return ErrUnavailable
}

func (s *nativeStore) CreateDevice(ctx context.Context, key, code string, offline bool, expires time.Time) error {
	return s.transact(ctx, func(l *localCredentials) error { return l.CreateDevice(ctx, key, code, offline, expires) })
}

func (s *nativeStore) BindBrowser(ctx context.Context, code string, c BrowserChallenge) error {
	return s.transact(ctx, func(l *localCredentials) error { return l.BindBrowser(ctx, code, c) })
}

func (s *nativeStore) ClaimBrowser(ctx context.Context, binding string) (string, Device, error) {
	var key string
	var d Device
	err := s.transact(ctx, func(l *localCredentials) error {
		var err error
		key, d, err = l.ClaimBrowser(ctx, binding)
		return err
	})
	if err != nil {
		return "", Device{}, err
	}
	return key, d, nil
}

func (s *nativeStore) ApproveDevice(ctx context.Context, key string, d Device) error {
	return s.transact(ctx, func(l *localCredentials) error { return l.ApproveDevice(ctx, key, d) })
}

// A read or conflict retry may outlast a grant. Check its deadline again
// against the issuer clock on each attempt without moving time backwards.
func transitionTime(now time.Time) time.Time {
	if current := time.Now(); current.After(now) {
		return current
	}
	return now
}

func (s *nativeStore) RedeemDevice(ctx context.Context, key, initial string, now time.Time) (Device, error) {
	var d Device
	err := s.transact(ctx, func(l *localCredentials) error {
		var err error
		d, err = l.RedeemDevice(ctx, key, initial, transitionTime(now))
		return err
	})
	if err != nil {
		return Device{}, err
	}
	return d, nil
}

func (s *nativeStore) ConsumeAssertion(ctx context.Context, key string, expires time.Time) error {
	return s.transact(ctx, func(l *localCredentials) error { return l.ConsumeAssertion(ctx, key, expires) })
}

func (s *nativeStore) RotateRefresh(ctx context.Context, old, next string, now time.Time) (Device, error) {
	var d Device
	err := s.transact(ctx, func(l *localCredentials) error {
		var err error
		d, err = l.RotateRefresh(ctx, old, next, transitionTime(now))
		return err
	})
	if err != nil {
		return Device{}, err
	}
	return d, nil
}

func (s *nativeStore) RevokeRefresh(ctx context.Context, key string, now time.Time) error {
	return s.transact(ctx, func(l *localCredentials) error { return l.RevokeRefresh(ctx, key, transitionTime(now)) })
}
