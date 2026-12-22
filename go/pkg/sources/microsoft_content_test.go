// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sources

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

type microsoftTestTransport func(*http.Request) (*http.Response, error)

func (f microsoftTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type microsoftTestResolver func(context.Context, string, string) ([]netip.Addr, error)

func (f microsoftTestResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}
func microsoftPublicResolver() MicrosoftIPResolver {
	return microsoftTestResolver(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	})
}
func microsoftTestResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestM365QuickXorVectors(t *testing.T) {
	for _, fixture := range []struct {
		data []byte
		hex  string
	}{
		{nil, "0000000000000000000000000000000000000000"},
		{[]byte("a"), "6100000000000000000000000100000000000000"},
		{[]byte("abc"), "6110c31800000000000000000300000000000000"},
		// 11 and 160 are coprime: 160 successive low bits fill all 160 bits.
		{bytes.Repeat([]byte{1}, 160), "ffffffffffffffffffffffff5fffffffffffffff"},
		// A second cycle cancels every bit, leaving only the encoded length.
		{bytes.Repeat([]byte{1}, 320), "0000000000000000000000004001000000000000"},
	} {
		digest, err := base64.StdEncoding.DecodeString(microsoftQuickXor(fixture.data))
		require.NoError(t, err)
		require.Equal(t, fixture.hex, hex.EncodeToString(digest))
	}
}

func TestM365RedirectOriginValidation(t *testing.T) {
	hosts := map[string]bool{"contoso.sharepoint.com": true}
	for _, raw := range []string{
		"https://evil.example/file?secret=capability",
		"https://contoso.sharepoint.com.evil.example/file",
		"http://contoso.sharepoint.com/file",
		"https://user@contoso.sharepoint.com/file",
		"https://contoso.sharepoint.com:444/file",
		"https://contoso.sharepoint.com/file#fragment",
		"https://127.0.0.1/file",
		"/file",
	} {
		_, err := microsoftDownloadURL(raw, hosts)
		require.Error(t, err, raw)
		require.NotContains(t, err.Error(), "secret=capability")
	}
	for _, raw := range []string{"https://contoso.sharepoint.com/file?token=capability", "https://contoso.sharepoint.com:443/file"} {
		_, err := microsoftDownloadURL(raw, hosts)
		require.NoError(t, err)
	}
	for _, ip := range []string{"127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "169.254.169.254", "0.0.0.0", "255.255.255.255", "224.0.0.1", "::1", "::", "fc00::1", "fe80::1", "ff02::1", "::ffff:127.0.0.1"} {
		require.False(t, microsoftPublicIP(netip.MustParseAddr(ip)), ip)
	}
}

func TestM365DownloadRejectsMixedDNSAndResolverErrors(t *testing.T) {
	for _, addresses := range [][]netip.Addr{nil, {netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("10.0.0.1")}} {
		c := &CollaborationConnector{MicrosoftResolver: microsoftTestResolver(func(context.Context, string, string) ([]netip.Addr, error) { return addresses, nil }), DownloadTransport: microsoftTestTransport(func(*http.Request) (*http.Response, error) {
			t.Fatal("rejected DNS must not reach transport")
			return nil, nil
		})}
		_, err := c.microsoftDownload(t.Context(), "https://contoso.sharepoint.com/file?secret=capability", map[string]bool{"contoso.sharepoint.com": true})
		require.Error(t, err)
		require.NotContains(t, err.Error(), "secret=capability")
	}
	c := &CollaborationConnector{MicrosoftResolver: microsoftTestResolver(func(context.Context, string, string) ([]netip.Addr, error) {
		return nil, errors.New("secret DNS error")
	})}
	_, err := c.microsoftDownload(t.Context(), "https://contoso.sharepoint.com/file", map[string]bool{"contoso.sharepoint.com": true})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret DNS error")
}

func TestM365DownloadNeverFollowsRedirectOrLeaksCapabilities(t *testing.T) {
	for _, scenario := range []string{"redirect", "transport-error", "truncated"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			c := &CollaborationConnector{MicrosoftResolver: microsoftPublicResolver(), DownloadTransport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Empty(t, r.Header.Get("Authorization"))
				require.Empty(t, r.Header.Get("Cookie"))
				switch scenario {
				case "redirect":
					response := microsoftTestResponse(302, "")
					response.Header.Set("Location", "https://evil.example/stolen")
					return response, nil
				case "transport-error":
					return nil, errors.New("https://contoso.sharepoint.com?secret=capability")
				default:
					return &http.Response{StatusCode: 200, Body: io.NopCloser(&microsoftBrokenReader{})}, nil
				}
			})}
			_, err := c.microsoftDownload(t.Context(), "https://contoso.sharepoint.com/file?secret=capability", map[string]bool{"contoso.sharepoint.com": true})
			require.Error(t, err)
			require.NotContains(t, err.Error(), "secret=capability")
			require.Equal(t, 1, calls)
		})
	}
}

type microsoftBrokenReader struct{}

func (*microsoftBrokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestM365PinnedReadVerifiesRevisionMembershipAndIntegrity(t *testing.T) {
	for _, scenario := range []string{"success", "edited-before", "edited-after", "etag-after", "moved-out", "corrupt-hash", "wrong-size", "content-denied", "wrong-item", "graph-redirect"} {
		t.Run(scenario, func(t *testing.T) {
			data := []byte("abc")
			item := microsoftFixture(t, `{"id":"file","name":"report.txt","size":3,"eTag":"etag1","webUrl":"https://contoso.sharepoint.com/sites/team/report.txt","parentReference":{"id":"root","driveId":"drive"},"file":{"mimeType":"text/plain","hashes":{"quickXorHash":"YRDDGAAAAAAAAAAAAwAAAAAAAAA="}}}`)
			snapshot := TokenSnapshot{Bearer: "pinned-secret", Expiry: time.Now().Add(time.Hour)}
			config := CollaborationConfig{DriveID: "drive", FolderItemID: "root"}
			reads, downloads := 0, 0
			c := &CollaborationConnector{APIBase: "https://graph.microsoft.com/v1.0", MicrosoftResolver: microsoftPublicResolver()}
			c.HTTPClient = &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, "graph.microsoft.com", r.URL.Hostname())
				require.Equal(t, "Bearer pinned-secret", r.Header.Get("Authorization"))
				switch r.URL.Path {
				case "/v1.0/drives/drive/items/file":
					reads++
					fresh := item
					if scenario == "wrong-item" {
						fresh.ID = "other"
					}
					if scenario == "edited-before" || (scenario == "edited-after" && reads > 1) {
						fresh.Size = 4
					}
					if scenario == "etag-after" && reads > 1 {
						fresh.ETag = "etag2"
					}
					if scenario == "moved-out" && reads > 1 {
						fresh.Parent.ID = "outside"
					}
					raw, _ := json.Marshal(fresh)
					return microsoftTestResponse(200, string(raw)), nil
				case "/v1.0/drives/drive/items/root":
					return microsoftTestResponse(200, `{"id":"root","folder":{},"root":{}}`), nil
				case "/v1.0/drives/drive/items/outside":
					return microsoftTestResponse(200, `{"id":"outside","folder":{},"root":{}}`), nil
				case "/v1.0/drives/drive/items/file/content":
					if scenario == "content-denied" {
						return microsoftTestResponse(403, "secret provider response"), nil
					}
					response := microsoftTestResponse(302, "")
					location := "https://contoso.sharepoint.com/file?secret=capability"
					if scenario == "graph-redirect" {
						location = "https://evil.example/file?secret=capability"
					}
					response.Header.Set("Location", location)
					return response, nil
				default:
					t.Fatalf("unexpected Graph request %s", r.URL.Path)
					return nil, nil
				}
			})}
			c.DownloadTransport = microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				downloads++
				require.Equal(t, "contoso.sharepoint.com", r.URL.Hostname())
				require.Empty(t, r.Header.Get("Authorization"))
				require.Empty(t, r.Header.Get("Cookie"))
				body := string(data)
				if scenario == "corrupt-hash" {
					body = "xyz"
				}
				if scenario == "wrong-size" {
					body = "abcd"
				}
				return microsoftTestResponse(200, body), nil
			})
			request := Request{SourceNamespace: "job/test"}
			pinned, err := c.microsoftSourceItem(request, config, item, item.Name)
			require.NoError(t, err)
			actual, _, err := c.microsoftPinnedContent(t.Context(), snapshot, request, config, pinned)
			if scenario == "success" {
				require.NoError(t, err)
				require.Equal(t, data, actual)
				require.Equal(t, 2, reads)
				require.Equal(t, 1, downloads)
			} else {
				require.Error(t, err)
				require.Empty(t, actual)
				require.NotContains(t, err.Error(), "secret")
				require.NotContains(t, err.Error(), "capability")
			}
		})
	}
}

func TestM365GraphPinsSnapshotInsteadOfOAuthToken(t *testing.T) {
	c := &CollaborationConnector{HTTPClient: &http.Client{Transport: &oauth2.Transport{Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "wrong-token"}), Base: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "Bearer pinned-token", r.Header.Get("Authorization"))
		return microsoftTestResponse(200, `{"id":"root","folder":{},"root":{}}`), nil
	})}}}
	_, err := c.microsoftItem(t.Context(), TokenSnapshot{Bearer: "pinned-token", Expiry: time.Now().Add(time.Hour)}, "drive", "root")
	require.NoError(t, err)
}

func TestM365EncryptedFileMarkedProtected(t *testing.T) {
	calls := 0
	c := &CollaborationConnector{Extractor: func(context.Context, string, string, []byte) ([]byte, error) {
		calls++
		return []byte("should not index"), nil
	}}
	item := microsoftFixture(t, `{"id":"file","name":"protected.docx","file":{"mimeType":"application/vnd.openxmlformats-officedocument.wordprocessingml.document"}}`)
	data := []byte{0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1, 0x00}
	text, err := c.microsoftExtract(t.Context(), item, data)
	require.Error(t, err)
	require.Contains(t, err.Error(), "protected")
	require.Empty(t, text)
	require.Zero(t, calls)
}

func TestM365CustomExtractorOutputValidated(t *testing.T) {
	for _, output := range [][]byte{{0xff}, {'a', 0, 'b'}, bytes.Repeat([]byte{'a'}, maxImportSourceObjectBytes+1)} {
		c := &CollaborationConnector{Extractor: func(context.Context, string, string, []byte) ([]byte, error) { return output, nil }}
		_, err := c.microsoftExtract(t.Context(), microsoftFixture(t, `{"id":"file","name":"a.txt","file":{}}`), []byte("abc"))
		require.Error(t, err)
	}
}

func TestM365DownloadRejectsOAuthTransport(t *testing.T) {
	c := &CollaborationConnector{MicrosoftResolver: microsoftPublicResolver(), DownloadTransport: &oauth2.Transport{Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "must-not-send"})}}
	_, err := c.microsoftDownload(t.Context(), "https://contoso.sharepoint.com/file", map[string]bool{"contoso.sharepoint.com": true})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "must-not-send")
}

func TestM365ProtectedPDFDoesNotReachCustomExtractor(t *testing.T) {
	c := &CollaborationConnector{Extractor: func(context.Context, string, string, []byte) ([]byte, error) {
		t.Fatal("protected PDF must not reach extractor")
		return nil, nil
	}}
	_, err := c.microsoftExtract(t.Context(), microsoftFixture(t, `{"id":"file","name":"protected.pdf","file":{"mimeType":"application/pdf"}}`), []byte("%PDF-1.7\ntrailer<</Encrypt 9 0 R>>"))
	require.Error(t, err)
}

func TestM365ContentRevisionUsesHashAndSizeWithETagFallback(t *testing.T) {
	item := microsoftFixture(t, `{"id":"file","size":3,"eTag":"metadata1","file":{"hashes":{"quickXorHash":"YRDDGAAAAAAAAAAAAwAAAAAAAAA="}}}`)
	initial, err := microsoftContentRevision(item)
	require.NoError(t, err)
	item.ETag = "metadata2"
	next, err := microsoftContentRevision(item)
	require.NoError(t, err)
	require.Equal(t, initial, next, "metadata-only edits must reuse extracted content")
	item.Size = 4
	next, err = microsoftContentRevision(item)
	require.NoError(t, err)
	require.NotEqual(t, initial, next)
	item.File.Hashes.QuickXorHash = ""
	next, err = microsoftContentRevision(item)
	require.NoError(t, err)
	require.Contains(t, next, "etag:metadata2")
	item.ETag = ""
	_, err = microsoftContentRevision(item)
	require.Error(t, err)
	item.File.Hashes.QuickXorHash = "malformed"
	_, err = microsoftContentRevision(item)
	require.Error(t, err)
}

func TestM365CanonicalURLNeverRetainsQueryCapabilities(t *testing.T) {
	u, err := microsoftWebURL("https://Contoso.sharepoint.com:443/sites/team/file?downloadToken=secret#fragment")
	require.NoError(t, err)
	require.Equal(t, "https://contoso.sharepoint.com/sites/team/file", u.String())
	for _, raw := range []string{"https://evil.example/file", "https://contoso.sharepoint.com.evil.example/file", "https://user@contoso.sharepoint.com/file", "http://contoso.sharepoint.com/file", "https://contoso.sharepoint.com:444/file"} {
		_, err := microsoftWebURL(raw)
		require.Error(t, err)
	}
}

func TestM365DNSRebindingRejectedAtConnection(t *testing.T) {
	calls := 0
	c := &CollaborationConnector{MicrosoftResolver: microsoftTestResolver(func(context.Context, string, string) ([]netip.Addr, error) {
		calls++
		if calls == 1 {
			return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	})}
	_, err := c.microsoftDownload(t.Context(), "https://contoso.sharepoint.com/file?secret=capability", map[string]bool{"contoso.sharepoint.com": true})
	require.Error(t, err)
	require.Equal(t, 2, calls, "validate before request and again at connection time")
	require.NotContains(t, err.Error(), "secret=capability")
}

func TestM365CoverageReasonsExcludeExtractorProse(t *testing.T) {
	item := microsoftFixture(t, `{"id":"file","name":"report.txt","file":{"mimeType":"text/plain"}}`)
	c := &CollaborationConnector{Extractor: func(context.Context, string, string, []byte) ([]byte, error) {
		return nil, errors.New("private provider prose with secret URL")
	}}
	_, err := c.microsoftExtract(t.Context(), item, []byte("report"))
	var failure *microsoftItemFailure
	require.ErrorAs(t, err, &failure)
	require.Equal(t, microsoftUnreadable, failure.Reason)
	require.NotContains(t, err.Error(), "private")
	item.Name = "legacy.doc"
	_, err = c.microsoftExtract(t.Context(), item, []byte{0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1})
	require.ErrorAs(t, err, &failure)
	require.Equal(t, microsoftUnsupported, failure.Reason)
}

func TestM365RejectsNonPublicSpecialAddressRanges(t *testing.T) {
	for _, raw := range []string{"100.100.100.200", "192.0.0.1", "198.18.0.1", "240.0.0.1", "64:ff9b::7f00:1", "64:ff9b:1::a00:1", "2002:7f00:1::1", "2001::1", "fec0::1", "192.0.2.1", "198.51.100.1", "203.0.113.1", "2001:db8::1"} {
		require.False(t, microsoftPublicIP(netip.MustParseAddr(raw)), raw)
	}
	for _, raw := range []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"} {
		require.True(t, microsoftPublicIP(netip.MustParseAddr(raw)), raw)
	}
}

func TestM365ProtectedPDFNameEscapes(t *testing.T) {
	for _, name := range []string{"/Encrypt", "/#45ncrypt", "/Encr#79pt", "/Encr#79#70t"} {
		require.True(t, microsoftProtectedPDF([]byte("%PDF-1.7\ntrailer<<"+name+" 9 0 R>>")), name)
	}
	require.False(t, microsoftProtectedPDF([]byte("%PDF-1.7\ntrailer<</EncryptMetadata false>>")))
	require.False(t, microsoftProtectedPDF([]byte("plain text /Encrypt")))
}

func TestMicrosoftAttachmentBudgetIsDocumentLocal(t *testing.T) {
	fixture := newMicrosoftConnectorFixture(t)
	fixture.connector.Extractor = func(ctx context.Context, _, _ string, data []byte) ([]byte, error) {
		expired, cancel := context.WithTimeoutCause(ctx, 0, errAttachmentTimeout)
		defer cancel()
		return attachmentCommand(expired, data, "unused")
	}
	_, err := fixture.connector.microsoftExtract(t.Context(), fixture.items["file"], []byte("abc"))
	var failure *microsoftItemFailure
	require.ErrorAs(t, err, &failure)
	require.Equal(t, microsoftUnreadable, failure.Reason)
}
