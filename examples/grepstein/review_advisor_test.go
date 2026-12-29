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

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReviewAdvisorBoundedAndPrivate(t *testing.T) {
	t.Setenv("GREPSTEIN_ADVISOR_URL", "https://inference.example/ai/v1/chat/completions")
	t.Setenv("GREPSTEIN_ADVISOR_MODEL", "generators/advisor")
	t.Setenv("GREPSTEIN_ADVISOR_KEY", "dedicated")
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "dedicated")
	if _, ok := configuredAdvisor(); ok {
		t.Fatal("reused reviewer credential")
	}
	t.Setenv("GREPSTEIN_REVIEW_API_KEY", "writer")
	a, ok := configuredAdvisor()
	if !ok {
		t.Fatal("configuration")
	}
	calls := 0
	status := 200
	output := `{"choices":[{"message":{"content":"Check row two"},"finish_reason":"stop"}]}`
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		raw, _ := io.ReadAll(r.Body)
		if r.URL.String() != a.endpoint || r.Header.Get("Authorization") != "Bearer dedicated" ||
			!strings.Contains(string(raw), "reading one") || strings.Contains(string(raw), "writer") {
			t.Fatal("unexpected advisor request")
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Location": {"https://unrelated.example/"}}, Body: io.NopCloser(strings.NewReader(output))}, nil
	})}
	view := reviewComparison{Primary: "reading one", Secondary: "reading two"}
	if got, err := a.compare(context.Background(), client, "candidate", view); err != nil || got != "Check row two" {
		t.Fatal(got, err)
	}
	status = 307
	if _, err := a.compare(context.Background(), client, "candidate", view); err == nil || calls != 2 {
		t.Fatal("followed redirect")
	}
	status = 200
	for _, invalid := range []string{strings.Replace(output, "stop", "length", 1), strings.Repeat("a", 65537), `{"choices":[]}`} {
		output = invalid
		if _, err := a.compare(context.Background(), client, "candidate", view); err == nil {
			t.Fatal("accepted bad output")
		}
	}
	if _, err := a.compare(context.Background(), client, strings.Repeat("x", 49153), view); err == nil || calls != 5 {
		t.Fatal("input bound")
	}
}

func TestAdvisorBindsPrivateImageAndRequiresSeparateOptIn(t *testing.T) {
	root := t.TempDir()
	t.Setenv("GREPSTEIN_ADVISOR_PAGE_DIR", root)
	digest := strings.Repeat("a", 64)
	dir := filepath.Join(root, digest)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(img image.Image) string {
		var buf bytes.Buffer
		if err := png.Encode(&buf, img); err != nil {
			t.Fatal(err)
		}
		buf.WriteString("PRIVATE_METADATA")
		if err := os.WriteFile(filepath.Join(dir, "2.png"), buf.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		return reviewHash(buf.Bytes())
	}
	b := &pageVerification{PDF: digest, Artifact: correctedUnits, Page: 27, First: 26}
	photo := advisorPage{binding: b, digest: write(image.NewGray(image.Rect(0, 0, 32, 16)))}
	if got, err := (advisorPage{binding: b}).read(nil); err != nil || got != photo.digest {
		t.Fatal("review digest differs from the full staged file", err)
	}
	a := reviewAdvisor{"https://model.invalid/ai/v1/chat/completions", "vision", "advice-only"}
	calls := 0
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		body, _ := io.ReadAll(r.Body)
		_, imageURL, attached := bytes.Cut(body, []byte("data:image/png;base64,"))
		if (calls > 1) != attached || bytes.Contains(body, []byte(digest)) {
			t.Fatal("unexpected disclosure")
		}
		if attached {
			encoded, _, _ := bytes.Cut(imageURL, []byte{'"'})
			raw, err := base64.StdEncoding.DecodeString(string(encoded))
			if err != nil || bytes.Contains(raw, []byte("PRIVATE_METADATA")) || bytes.Contains(raw, []byte("HIDDEN")) {
				t.Fatal("non-pixel data in advisor image", err)
			}
			img, err := png.Decode(bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			if calls == 3 && (color.Gray16Model.Convert(img.At(0, 0)) != color.White || color.Gray16Model.Convert(img.At(1, 0)) != color.Black) {
				t.Fatal("visible colors changed")
			}
			if indexed, ok := img.(*image.Paletted); calls == 3 && ok && len(indexed.Palette) != 2 {
				t.Fatal("retained unused or duplicate palette entries")
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"choices":[{"message":{"content":"Check row"},"finish_reason":"stop"}]}`))}, nil
	})}
	ask := func(p advisorPage) error {
		_, err := a.checklist(t.Context(), client, "candidate", reviewComparison{Primary: "one", Secondary: "two"}, p)
		return err
	}
	if ask(advisorPage{binding: b}) != nil || ask(photo) != nil {
		t.Fatal("comparison unavailable")
	}
	// Neither unused palette entries nor source metadata are visible.
	indexed := image.NewPaletted(image.Rect(0, 0, 3, 1), color.Palette{
		color.Black, color.RGBA{'H', 'I', 'D', 255}, color.RGBA{'D', 'E', 'N', 255}, color.White, color.Black,
	})
	indexed.Pix[0], indexed.Pix[2] = 3, 4
	photo.digest = write(indexed)
	if err := ask(photo); err != nil {
		t.Fatal(err)
	}
	b.Page = 26
	if ask(photo) == nil {
		t.Fatal("wrong page")
	}
	b.Page = 27
	replacement := write(image.NewGray(image.Rect(0, 0, 10, 10)))
	if ask(photo) == nil {
		t.Fatal("stale image")
	}
	photo.digest = replacement
	b.PDF = "../" + digest
	if ask(photo) == nil {
		t.Fatal("unbound object")
	}
	b.PDF = digest
	photo.digest = write(image.NewRGBA(image.Rect(0, 0, 10, 10)))
	if ask(photo) == nil {
		t.Fatal("hidden color channels")
	}
	photo.digest = write(image.NewGray(image.Rect(0, 0, 4097, 1)))
	if ask(photo) == nil || calls != 3 {
		t.Fatal("unexpected disclosure", calls)
	}
}
