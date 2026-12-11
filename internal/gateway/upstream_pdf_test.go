package gateway

import (
	"bytes"
	"encoding/json"
	"testing"

	"opencode2api/internal/config"
)

func TestTrimPDFFilePartsKeepsNewest(t *testing.T) {
	chat := `{"model":"m","messages":[{"role":"user","content":[` +
		`{"type":"file","file":{"filename":"one.pdf","file_data":"data:application/pdf;base64,AA=="}},` +
		`{"type":"text","text":"keep me"},` +
		`{"type":"file","file":{"filename":"two.pdf","file_data":"data:application/pdf;base64,AA=="}},` +
		`{"type":"file","file":{"filename":"three.pdf","file_data":"data:application/pdf;base64,AA=="}},` +
		`{"type":"file","file":{"filename":"four.pdf","file_data":"data:application/pdf;base64,AA=="}}]}]}`

	got := trimPDFFileParts(map[config.Tier][]byte{config.TierZen: []byte(chat)}, 3)[config.TierZen]

	for _, want := range []string{`"two.pdf"`, `"three.pdf"`, `"four.pdf"`, `"keep me"`} {
		if !bytes.Contains(got, []byte(want)) {
			t.Fatalf("kept body lost %s: %s", want, got)
		}
	}
	if bytes.Contains(got, []byte("one.pdf")) {
		t.Fatalf("oldest PDF was not dropped: %s", got)
	}
}

func TestTrimPDFFilePartsLeavesSmallAndNonPDFBodies(t *testing.T) {
	within := []byte(`{"input":[{"type":"message","content":[` +
		`{"type":"input_file","filename":"a.pdf","file_data":"data:application/pdf;base64,AA=="},` +
		`{"type":"input_file","filename":"b.pdf","file_data":"data:application/pdf;base64,AA=="}]}]}`)
	image := []byte(`{"input":[{"type":"message","content":[` +
		`{"type":"input_file","filename":"a.png","file_data":"data:image/png;base64,AA=="},` +
		`{"type":"input_file","filename":"b.png","file_data":"data:image/png;base64,AA=="},` +
		`{"type":"input_file","filename":"c.png","file_data":"data:image/png;base64,AA=="},` +
		`{"type":"input_file","filename":"d.png","file_data":"data:image/png;base64,AA=="}]}]}`)

	out := trimPDFFileParts(map[config.Tier][]byte{
		config.TierZen: []byte(within),
		config.TierGo:  image,
	}, 3)

	if !bytes.Equal(out[config.TierZen], within) {
		t.Fatalf("two PDFs should pass unchanged, got %s", out[config.TierZen])
	}
	if !bytes.Equal(out[config.TierGo], image) {
		t.Fatalf("non-PDF files must not be trimmed, got %s", out[config.TierGo])
	}

	var payload map[string]any
	if err := json.Unmarshal(out[config.TierZen], &payload); err != nil {
		t.Fatalf("body is no longer valid JSON: %v", err)
	}
}
