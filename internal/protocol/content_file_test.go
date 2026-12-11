package protocol

import "testing"

// An OpenCode read result carries an image as {"type":"file","uri":"data:..."}.
// The free tier rejects file parts and asks for image_url, so the pair must be
// decoded and re-encoded as an image part.
func TestFileDataURIImageBecomesImageURL(t *testing.T) {
	value := []any{map[string]any{"type": "file", "uri": "data:image/png;base64,iVBORw0KGgo="}}

	blocks, err := decodeOpenAIBlocksChecked(value)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(blocks) != 1 || blocks[0].Kind != "file" || blocks[0].Data == "" || blocks[0].MediaType != "image/png" {
		t.Fatalf("unexpected blocks: %+v", blocks)
	}

	encoded, ok := encodeChatBlocks(blocks).([]any)
	if !ok || len(encoded) != 1 {
		t.Fatalf("unexpected encoding: %+v", encodeChatBlocks(blocks))
	}
	part, _ := encoded[0].(map[string]any)
	if part["type"] != "image_url" {
		t.Fatalf("expected image_url part, got %+v", part)
	}
	image, _ := part["image_url"].(map[string]any)
	if image["url"] != "data:image/png;base64,iVBORw0KGgo=" {
		t.Fatalf("unexpected url: %+v", image["url"])
	}
}

// A PDF file part must stay a file part: only images move to image_url.
func TestFilePDFStaysFilePart(t *testing.T) {
	value := []any{map[string]any{"type": "file", "uri": "data:application/pdf;base64,JVBERi0="}}

	blocks, err := decodeOpenAIBlocksChecked(value)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	encoded, ok := encodeChatBlocks(blocks).([]any)
	if !ok || len(encoded) != 1 {
		t.Fatalf("unexpected encoding: %+v", encodeChatBlocks(blocks))
	}
	part, _ := encoded[0].(map[string]any)
	if part["type"] != "file" {
		t.Fatalf("expected file part, got %+v", part)
	}
}
