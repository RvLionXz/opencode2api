package gateway

import (
	"encoding/json"
	"strings"
	"testing"

	"opencode2api/internal/config"
)

// A long session can carry dozens of old screenshots. Converting every image
// file part inlines them all and the upstream takes longer than the header
// timeout, so only the newest maxRecentImages are converted.
func TestRewriteImageFilePartsKeepsOnlyRecent(t *testing.T) {
	png := "data:image/png;base64,iVBORw0KGgo="
	messages := []any{}
	for i := 0; i < maxRecentImages+3; i++ {
		messages = append(messages, map[string]any{
			"role":    "user",
			"content": []any{map[string]any{"type": "file", "uri": png}},
		})
	}
	body := []byte(`{"model":"m","messages":` + mustJSON(t, messages) + `}`)

	out := rewriteImageFileParts(map[config.Tier][]byte{config.TierZen: body})
	got := string(out[config.TierZen])

	converted := strings.Count(got, `"type":"image_url"`)
	if converted != maxRecentImages {
		t.Fatalf("converted %d images, want %d", converted, maxRecentImages)
	}
	remaining := strings.Count(got, `"type":"file"`)
	if remaining != 0 {
		t.Fatalf("kept %d file parts, want 0", remaining)
	}
	if strings.Count(got, "[gambar lama tidak dikirim]") != 3 {
		t.Fatalf("old images were not neutralized: %s", got)
	}
	// The newest image must be converted, the oldest must not.
	if !strings.Contains(got, `"image_url":{"url":"`+png+`"}`) {
		t.Fatalf("newest image was not converted")
	}
}

// A file part with the bytes inline (file_data) must not reach the upstream at
// all when it is older than the newest images; that is the shape that produced
// "file content parts are not supported" for an old message.
func TestRewriteImageFilePartsNeutralizesOldFileData(t *testing.T) {
	png := "data:image/png;base64,iVBORw0KGgo="
	old := map[string]any{"type": "file", "file": map[string]any{"filename": "old.png", "file_data": png}}
	messages := []any{map[string]any{"role": "user", "content": []any{old}}}
	for i := 0; i < maxRecentImages; i++ {
		messages = append(messages, map[string]any{
			"role":    "user",
			"content": []any{map[string]any{"type": "file", "uri": png}},
		})
	}
	body := []byte(`{"model":"m","messages":` + mustJSON(t, messages) + `}`)

	got := string(rewriteImageFileParts(map[config.Tier][]byte{config.TierZen: body})[config.TierZen])
	if strings.Contains(got, "old.png") || strings.Contains(got, `"type":"file"`) {
		t.Fatalf("old image data survived: %s", got)
	}
	if strings.Count(got, `"type":"image_url"`) != maxRecentImages {
		t.Fatalf("recent images were not converted: %s", got)
	}
}

func TestRewriteImageFilePartsNoImagesKeepsBody(t *testing.T) {
	body := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	out := rewriteImageFileParts(map[config.Tier][]byte{config.TierZen: body})
	if string(out[config.TierZen]) != string(body) {
		t.Fatalf("body changed without images: %s", out[config.TierZen])
	}
}

// An attachment from twenty messages ago is not worth failing the turn for:
// the gate rejects a request carrying any file part on a node without file
// support.
func TestDropOldFileParts(t *testing.T) {
	pdf := "data:application/pdf;base64,JVBERi0="
	messages := []any{}
	for i := 0; i < maxRecentFileMessages+4; i++ {
		messages = append(messages, map[string]any{
			"role":    "user",
			"content": []any{map[string]any{"type": "file", "file": map[string]any{"filename": "a.pdf", "file_data": pdf}}},
		})
	}
	payload := map[string]any{"messages": messages}
	if !dropOldFileParts(payload) {
		t.Fatal("expected old file parts to be dropped")
	}
	old := messages[0].(map[string]any)["content"].([]any)[0].(map[string]any)
	if old["type"] != "text" {
		t.Fatalf("old file part survived: %+v", old)
	}
	recent := messages[len(messages)-1].(map[string]any)["content"].([]any)[0].(map[string]any)
	if recent["type"] != "file" {
		t.Fatalf("recent file part was dropped: %+v", recent)
	}
}

func TestStripFileParts(t *testing.T) {
	body := []byte(`{"model":"m","messages":[{"role":"user","content":[{"type":"file","file":{"file_data":"data:application/pdf;base64,JVBERi0="}}]}]}`)
	out, changed := stripFileParts(map[config.Tier][]byte{config.TierZen: body})
	if !changed || strings.Contains(string(out[config.TierZen]), `"type":"file"`) {
		t.Fatalf("file part survived: %s", out[config.TierZen])
	}
}

// Inline image_url parts from older turns also count toward the request size;
// a long session can exceed the 32 MiB body cap and fail before it is even
// parsed. Only the newest images are kept.
func TestRewriteCapsInlineImageURLs(t *testing.T) {
	img := "data:image/png;base64,iVBORw0KGgo="
	messages := []any{}
	for i := 0; i < maxRecentImages+2; i++ {
		messages = append(messages, map[string]any{
			"role":    "user",
			"content": []any{map[string]any{"type": "image_url", "image_url": map[string]any{"url": img}}},
		})
	}
	body := []byte(`{"model":"m","messages":` + mustJSON(t, messages) + `}`)
	got := string(rewriteImageFileParts(map[config.Tier][]byte{config.TierZen: body})[config.TierZen])
	if n := strings.Count(got, `"type":"image_url"`); n != maxRecentImages {
		t.Fatalf("kept %d inline images, want %d", n, maxRecentImages)
	}
	if n := strings.Count(got, "[gambar lama tidak dikirim]"); n != 2 {
		t.Fatalf("dropped %d old images, want 2", n)
	}
}

func TestStripInlineBase64InToolText(t *testing.T) {
	textPayload := "data:image/png;base64," + strings.Repeat("A", 5000)
	imagePayload := "data:image/png;base64," + strings.Repeat("B", 200)
	body := []byte(`{"model":"m","messages":[{"role":"tool","content":"Image read: ` + textPayload + ` done"},{"role":"user","content":[{"type":"image_url","image_url":{"url":"` + imagePayload + `"}}]}]}`)

	got := string(rewriteImageFileParts(map[config.Tier][]byte{config.TierZen: body})[config.TierZen])
	if strings.Contains(got, strings.Repeat("A", 5000)) {
		t.Fatal("base64 inside tool text was not stripped")
	}
	if !strings.Contains(got, imagePayload) {
		t.Fatal("attachment image url must keep its bytes")
	}
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
