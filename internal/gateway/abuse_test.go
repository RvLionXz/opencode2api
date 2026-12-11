package gateway

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

// A file-part rejection is node-specific, so it must keep the scan going: the
// next exit can still serve the request with the attachment.
func TestFileContentRejectionKeepsScanning(t *testing.T) {
	body := []byte(`{"error":{"type":"invalid_request_error","message":".messages[20]: file content parts are not supported here; send the image as an image_url part"}}`)
	if isDeterministicClientResponse(400, body) {
		t.Fatal("file content rejection must not stop the exit scan")
	}

	context := []byte(`{"error":{"type":"invalid_request_error","message":"context_length_exceeded"}}`)
	if !isDeterministicClientResponse(400, context) {
		t.Fatal("context length rejection must stay deterministic")
	}
}

// A file-part rejection must be detectable without losing the body, so the
// strip fallback can still read it, and a real request-level error must not be
// mistaken for it.
func TestIsFilePartRejection(t *testing.T) {
	raw := `{"error":{"type":"invalid_request_error","message":".messages[8]: file content parts are not supported here; send the image as an image_url part"}}`
	resp := &http.Response{StatusCode: 400, Body: io.NopCloser(strings.NewReader(raw))}
	if !isFilePartRejection(resp) {
		t.Fatal("file-part rejection must be classified")
	}
	rest, _ := io.ReadAll(resp.Body)
	if string(rest) != raw {
		t.Fatalf("peek must restore the body, got %q", string(rest))
	}

	mass := &http.Response{StatusCode: 400, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"internal MaaS component rejected the request"}}`))}
	if !isFilePartRejection(mass) {
		t.Fatal("generic MaaS wording must count as a file-part rejection")
	}

	other := &http.Response{StatusCode: 400, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"context_length_exceeded"}}`))}
	if isFilePartRejection(other) {
		t.Fatal("context length rejection is not a file-part rejection")
	}
}
