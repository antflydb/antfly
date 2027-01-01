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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sources/internal/httpresponse"
	"golang.org/x/oauth2"
)

// Coverage reasons are safe, stable values. Provider/extractor prose must not
// become persisted diagnostics when the caller quarantines an individual file.
type microsoftCoverageReason string

const (
	microsoftProtected   microsoftCoverageReason = "protected"
	microsoftUnsupported microsoftCoverageReason = "format_not_supported"
	microsoftTooLarge    microsoftCoverageReason = "too_large"
	microsoftUnreadable  microsoftCoverageReason = "could_not_be_read"
)

type microsoftItemFailure struct{ Reason microsoftCoverageReason }

func (e *microsoftItemFailure) Error() string { return "Microsoft document " + string(e.Reason) }

// MicrosoftIPResolver is a trusted application/test dependency, not source config.
// Production defaults to the system resolver and pins the validated IP at dial.
type MicrosoftIPResolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

func (c *CollaborationConnector) microsoftGraphBase() string {
	if c.APIBase != "" {
		return strings.TrimRight(c.APIBase, "/")
	}
	return "https://graph.microsoft.com/v1.0"
}

func (c *CollaborationConnector) microsoftGraphClient() *http.Client {
	client := http.Client{Timeout: 60 * time.Second}
	if c.HTTPClient != nil {
		client = *c.HTTPClient
	}
	if client.Timeout <= 0 || client.Timeout > 60*time.Second {
		client.Timeout = 60 * time.Second
	}
	// Scope provenance belongs to the explicitly supplied snapshot. An injected
	// OAuth transport must not refresh or substitute a different token underneath.
	if transport, ok := client.Transport.(*oauth2.Transport); ok {
		client.Transport = transport.Base
	}
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client
}

func (c *CollaborationConnector) microsoftGraphResponse(ctx context.Context, snapshot TokenSnapshot, path string) (*http.Response, error) {
	if !snapshot.Expiry.After(time.Now()) || snapshot.Bearer == "" {
		return nil, fmt.Errorf("Microsoft snapshot expired")
	}
	target, err := microsoftGraphURL(c.microsoftGraphBase(), c.microsoftGraphBase()+path)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, ErrInvalidInput
	}
	request.Header.Set("Authorization", "Bearer "+snapshot.Bearer)
	request.Header.Set("User-Agent", "ISV|Antfly|Antfly/sources")
	response, err := c.microsoftGraphClient().Do(request)
	if err != nil {
		return nil, fmt.Errorf("Microsoft Graph request failed")
	}
	return response, nil
}

func microsoftResponseError(response *http.Response) error {
	return &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: response.StatusCode, RetryAt: httpresponse.RetryAt(response.Header.Values("Retry-After"), time.Now())}
}

func (c *CollaborationConnector) microsoftItem(ctx context.Context, snapshot TokenSnapshot, driveID, itemID string) (microsoftDriveItem, error) {
	var item microsoftDriveItem
	response, err := c.microsoftGraphResponse(ctx, snapshot, "/drives/"+url.PathEscape(driveID)+"/items/"+url.PathEscape(itemID))
	if err != nil {
		return item, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return item, microsoftResponseError(response)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20+1))
	if err != nil || len(data) > 1<<20 || json.Unmarshal(data, &item) != nil {
		return item, ErrInventoryIncomplete
	}
	if item.ID != itemID || (item.Parent.DriveID != "" && item.Parent.DriveID != driveID) || item.Deleted != nil {
		return microsoftDriveItem{}, ErrInventoryIncomplete
	}
	return item, nil
}

// Check membership both before and after content acquisition. Missing ancestry
// and cycles are inconclusive and never confer deletion authority.
func (c *CollaborationConnector) microsoftSelectedPath(ctx context.Context, snapshot TokenSnapshot, config CollaborationConfig, item microsoftDriveItem) (string, error) {
	seen := map[string]bool{}
	var parts []string
	for item.ID != config.FolderItemID {
		if item.Root != nil {
			return "", &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 403, Code: "outside_selection"}
		}
		if !microsoftPathName(item.Name) || !microsoftID(item.Parent.ID) || seen[item.ID] || len(seen) >= microsoftMaxScanItems {
			return "", ErrInventoryIncomplete
		}
		seen[item.ID] = true
		parts = append(parts, item.Name)
		parent, err := c.microsoftItem(ctx, snapshot, config.DriveID, item.Parent.ID)
		if err != nil {
			return "", err
		}
		if parent.Folder == nil {
			return "", ErrInventoryIncomplete
		}
		item = parent
	}
	slices.Reverse(parts)
	path := strings.Join(parts, "/")
	if !sourceObjectAllowed(path, config.Suffixes, config.Patterns, config.ExcludePatterns) {
		return "", &ProviderHTTPError{Provider: ProviderMicrosoft365, Status: 403, Code: "outside_selection"}
	}
	return path, nil
}

func microsoftContentRevision(item microsoftDriveItem) (string, error) {
	if item.File == nil || item.Folder != nil || item.Size < 0 {
		return "", ErrInventoryIncomplete
	}
	if hash := item.File.Hashes.QuickXorHash; hash != "" {
		decoded, err := base64.StdEncoding.DecodeString(hash)
		if err != nil || len(decoded) != 20 {
			return "", ErrInventoryIncomplete
		}
		return "quickxor:" + hash + ":" + strconv.FormatInt(item.Size, 10), nil
	}
	if item.ETag == "" {
		return "", ErrInventoryIncomplete
	}
	return "etag:" + item.ETag + ":" + strconv.FormatInt(item.Size, 10), nil
}

// QuickXor is Microsoft's non-cryptographic 160-bit integrity signal. Each byte
// is rotated by 11 bits; the little-endian length is XORed into the last 8 bytes.
// https://learn.microsoft.com/onedrive/developer/code-snippets/quickxorhash
func microsoftQuickXor(data []byte) string {
	var digest [20]byte
	for i, b := range data {
		bit := (i % 160) * 11 % 160
		index, shift := bit/8, uint(bit%8)
		digest[index] ^= b << shift
		if shift != 0 {
			digest[(index+1)%20] ^= b >> (8 - shift)
		}
	}
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(data)))
	for i, b := range length {
		digest[12+i] ^= b
	}
	return base64.StdEncoding.EncodeToString(digest[:])
}

// Persist only browser provenance, never download capabilities or query tokens.
func microsoftWebURL(raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" || parsed.User != nil || (parsed.Port() != "" && parsed.Port() != "443") || !strings.HasSuffix(strings.ToLower(parsed.Hostname()), ".sharepoint.com") || strings.ContainsAny(parsed.Hostname(), "%\\") {
		return nil, fmt.Errorf("invalid Microsoft browser origin")
	}
	// Office files may use the site viewer URL. Its sourcedoc GUID is the
	// document address. Preserve only that identifier from the provider query.
	query := parsed.Query()
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	if strings.HasSuffix(strings.ToLower(parsed.Path), "/_layouts/15/doc.aspx") {
		id := strings.ToLower(query.Get("sourcedoc"))
		if strings.HasPrefix(id, "{") && strings.HasSuffix(id, "}") {
			id = id[1 : len(id)-1]
		}
		if len(query["sourcedoc"]) != 1 || !canonicalID(id) {
			return nil, fmt.Errorf("invalid Microsoft document viewer address")
		}
		parsed.RawQuery = url.Values{"sourcedoc": {"{" + id + "}"}}.Encode()
	}
	parsed.Fragment = ""
	parsed.Host = strings.ToLower(parsed.Hostname())
	return parsed, nil
}

func microsoftDownloadURL(raw string, hosts map[string]bool) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" || parsed.User != nil || parsed.Fragment != "" || (parsed.Port() != "" && parsed.Port() != "443") || !hosts[strings.ToLower(parsed.Hostname())] {
		return nil, fmt.Errorf("Microsoft download origin rejected")
	}
	return parsed, nil
}

// Shared address space, protocol/documentation/benchmark ranges and IPv6
// transition mechanisms are not public download origins. In particular CGNAT
// includes metadata endpoints that netip.IsPrivate (RFC1918) does not catch.
var microsoftNonPublicNetworks = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("fec0::/10"),
}

func microsoftPublicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsValid() || !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return false
	}
	for _, prefix := range microsoftNonPublicNetworks {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

func microsoftResolvePublic(ctx context.Context, resolver MicrosoftIPResolver, host string) ([]netip.Addr, error) {
	addresses, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(addresses) == 0 {
		return nil, fmt.Errorf("Microsoft download DNS validation failed")
	}
	for _, ip := range addresses {
		if !microsoftPublicIP(ip) {
			return nil, fmt.Errorf("Microsoft download IP rejected")
		}
	}
	return addresses, nil
}

// No proxy, cookie jar, credentials or redirects. At dial, resolve again and use
// the checked IP directly so a second DNS lookup cannot rebind to a private IP.
func (c *CollaborationConnector) microsoftDownload(ctx context.Context, raw string, hosts map[string]bool) ([]byte, error) {
	target, err := microsoftDownloadURL(raw, hosts)
	if err != nil {
		return nil, err
	}
	resolver := c.MicrosoftResolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	if _, err = microsoftResolvePublic(ctx, resolver, target.Hostname()); err != nil {
		return nil, err
	}
	transport := c.DownloadTransport
	// A caller may inject a plain transport for network policy or fixtures, but
	// an OAuth transport is incompatible with a credential-free download client.
	if _, ok := transport.(*oauth2.Transport); ok {
		return nil, fmt.Errorf("Microsoft download transport must be credential-free")
	}
	if transport == nil {
		dialer := &net.Dialer{Timeout: 15 * time.Second}
		safeTransport := &http.Transport{TLSHandshakeTimeout: 15 * time.Second, ResponseHeaderTimeout: 30 * time.Second, DisableCompression: true}
		safeTransport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil || !strings.EqualFold(host, target.Hostname()) || port != "443" {
				return nil, fmt.Errorf("Microsoft download connection rejected")
			}
			ips, err := microsoftResolvePublic(ctx, resolver, host)
			if err != nil {
				return nil, err
			}
			for _, ip := range ips {
				connection, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if err == nil {
					return connection, nil
				}
			}
			return nil, fmt.Errorf("Microsoft download connection failed")
		}
		transport = safeTransport
		defer safeTransport.CloseIdleConnections()
	}
	client := &http.Client{Transport: transport, Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("Microsoft download request invalid")
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("Microsoft download failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, microsoftResponseError(response)
	}
	var data []byte
	if limited, _ := ctx.Value(microsoftPreviewDownloadLimit{}).(bool); limited {
		data, err = io.ReadAll(io.LimitReader(response.Body, microsoftPreviewFileBytes+1))
		if len(data) > microsoftPreviewFileBytes {
			return nil, &microsoftItemFailure{Reason: microsoftTooLarge}
		}
	} else {
		data, err = readBounded(response.Body)
	}
	if err != nil {
		return nil, fmt.Errorf("Microsoft download exceeds byte limit or was interrupted")
	}
	return data, nil
}

// One snapshot supplies all metadata and Graph requests for the operation.
// Preauthenticated download URLs never leave this call in state or errors.
func (c *CollaborationConnector) microsoftPinnedContent(ctx context.Context, snapshot TokenSnapshot, r Request, config CollaborationConfig, item Item) ([]byte, microsoftDriveItem, error) {
	before, _, err := c.microsoftSelectedItem(ctx, snapshot, r, config, item)
	revision := configString(item.Metadata, "content_revision")
	if err != nil {
		return nil, before, err
	}
	actual, err := microsoftContentRevision(before)
	if err != nil {
		return nil, before, err
	}
	if actual != revision {
		return nil, before, &RevisionChangedError{Expected: revision, Actual: actual}
	}
	if before.Size > maxImportSourceObjectBytes {
		return nil, before, &microsoftItemFailure{Reason: microsoftTooLarge}
	}
	web, err := microsoftWebURL(before.WebURL)
	if err != nil {
		return nil, before, err
	}
	response, err := c.microsoftGraphResponse(ctx, snapshot, "/drives/"+url.PathEscape(config.DriveID)+"/items/"+url.PathEscape(before.ID)+"/content")
	if err != nil {
		return nil, before, err
	}
	if response.StatusCode != http.StatusFound {
		response.Body.Close()
		return nil, before, microsoftResponseError(response)
	}
	location := response.Header.Get("Location")
	response.Body.Close()
	data, err := c.microsoftDownload(ctx, location, map[string]bool{web.Hostname(): true})
	if err != nil {
		return nil, before, err
	}
	after, path, err := c.microsoftSelectedItem(ctx, snapshot, r, config, item)
	if err != nil {
		return nil, after, err
	}
	next, err := microsoftContentRevision(after)
	if err != nil {
		return nil, after, err
	}
	if next != revision || before.ETag != after.ETag {
		return nil, after, &RevisionChangedError{Expected: revision, Actual: next}
	}
	current, err := c.microsoftSourceItem(r, config, after, path)
	if err != nil {
		return nil, after, err
	}
	if current.Revision != item.Revision {
		return nil, after, &RevisionChangedError{Expected: item.Revision, Actual: current.Revision}
	}
	if int64(len(data)) != after.Size || (after.File.Hashes.QuickXorHash != "" && microsoftQuickXor(data) != after.File.Hashes.QuickXorHash) {
		return nil, after, &microsoftItemFailure{Reason: microsoftUnreadable}
	}
	return data, after, nil
}

func (c *CollaborationConnector) microsoftExtract(ctx context.Context, item microsoftDriveItem, data []byte) ([]byte, error) {
	// Encrypted modern Office files use an OLE container. Do not let a custom
	// extractor turn that into searchable ciphertext or strip the protection.
	ole := []byte{0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1}
	if bytes.HasPrefix(data, ole) {
		reason := microsoftUnsupported
		ext := strings.ToLower(filepath.Ext(item.Name))
		if ext == ".docx" || ext == ".pptx" || ext == ".xlsx" {
			reason = microsoftProtected
		}
		return nil, &microsoftItemFailure{Reason: reason}
	}
	if microsoftProtectedPDF(data) {
		return nil, &microsoftItemFailure{Reason: microsoftProtected}
	}
	extract := c.Extractor
	if extract == nil {
		extract = ExtractAttachmentText
	}
	if item.File == nil {
		return nil, ErrInvalidInput
	}
	var text []byte
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		text, err = extract(ctx, item.Name, item.File.MIME, data)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil {
			break
		}
		var cooldown interface{ AntflyRetryAfter() time.Time }
		retryAt := time.Time{}
		if errors.As(err, &cooldown) {
			retryAt = cooldown.AntflyRetryAfter()
		}
		if IsRateLimited(err) {
			return nil, &ProviderHTTPError{Provider: "extractor", Status: 429, Code: "rate_limited", RetryAt: retryAt}
		}
		if retryAt.After(time.Now()) {
			return nil, &ProviderHTTPError{Provider: "extractor", Status: 503, Code: "retry_later", RetryAt: retryAt}
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		var transient interface{ Retryable() bool }
		if !errors.As(err, &transient) || !transient.Retryable() {
			break
		}
	}

	if err != nil {
		reason := microsoftUnreadable
		if errors.Is(err, ErrInvalidInput) {
			reason = microsoftUnsupported
		}
		return nil, &microsoftItemFailure{Reason: reason}
	}
	if len(text) > maxImportSourceObjectBytes {
		return nil, &microsoftItemFailure{Reason: microsoftTooLarge}
	}
	if !utf8.Valid(text) || bytes.IndexByte(text, 0) >= 0 || (len(bytes.TrimSpace(text)) == 0 && len(data) > 0) {
		return nil, &microsoftItemFailure{Reason: microsoftUnreadable}
	}
	if limited, _ := ctx.Value(microsoftPreviewDownloadLimit{}).(bool); limited && len(text) > 8192 {
		text = text[:8192]
		for !utf8.Valid(text) {
			text = text[:len(text)-1]
		}
		text = append([]byte(nil), text...)
	}
	return text, nil
}

// PDF name tokens can hex-escape individual bytes (for example /Encr#79pt).
// Recognize that form too before handing potentially encrypted data to an
// external extractor. Conservative detection also rejects literal occurrences.
func microsoftProtectedPDF(data []byte) bool {
	if !bytes.HasPrefix(data, []byte("%PDF-")) {
		return false
	}
	for i := 0; i < len(data); i++ {
		if data[i] != '/' {
			continue
		}
		var name [8]byte
		length := 0
		for j := i + 1; j < len(data) && length < len(name); j++ {
			b := data[j]
			if bytes.IndexByte([]byte(" \t\r\n\f\x00()<>{}[]/%"), b) >= 0 {
				break
			}
			if b == '#' && j+2 < len(data) {
				value, err := strconv.ParseUint(string(data[j+1:j+3]), 16, 8)
				if err != nil {
					break
				}
				b = byte(value)
				j += 2
			}
			name[length] = b
			length++
		}
		if string(name[:length]) == "Encrypt" {
			return true
		}
	}
	return false
}
