package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"opencode2api/internal/config"
	"opencode2api/internal/warp"
	"strings"
	"testing"
	"time"

	wire "opencode2api/internal/protocol"
)

type cooldownHintForTest struct{ delay time.Duration }

func (e cooldownHintForTest) Error() string             { return "test cooling exit" }
func (e cooldownHintForTest) RetryAfter() time.Duration { return e.delay }

func TestWARPUnavailableHTTPPreservesRetryAfter(t *testing.T) {
	err := fmt.Errorf("%w: %w", errWARPUnavailable, cooldownHintForTest{1500 * time.Millisecond})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeWARPUnavailable(w, wire.Chat, err, "test-request")
	}))
	defer server.Close()
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status=%d; want 503", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After=%q; want ceiling 2 seconds", got)
	}
	if !strings.Contains(string(body), "cooling") || !strings.Contains(string(body), "warp_unavailable") {
		t.Fatalf("missing cooling explanation: %s", body)
	}
	t.Logf("local HTTP status=%d Retry-After=%s", resp.StatusCode, resp.Header.Get("Retry-After"))
}

func TestWARPUnavailableWithoutHintDoesNotInventRetry(t *testing.T) {
	rr := httptest.NewRecorder()
	writeWARPUnavailable(rr, wire.Chat, errWARPUnavailable, "test-request")
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d", rr.Code)
	}
	if rr.Header().Get("Retry-After") != "" {
		t.Fatal("invented Retry-After without a cooldown")
	}
}

func TestHealthUnavailableWhenWARPHasNoActiveExit(t *testing.T) {
	// A zero-value pool has a valid empty Snapshot; no registrar or tunnel starts.
	g, err := New(config.Config{Anonymous: true}, nil, nil, &warp.Pool{})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(g.handleHealth))
	defer server.Close()
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var health healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable || health.Ready {
		t.Fatalf("empty WARP pool reported ready: %+v", health)
	}
	if health.Warp == nil || health.Warp.Status != "unavailable" || health.Warp.Active != 0 {
		t.Fatalf("wrong WARP readiness: %+v", health.Warp)
	}
	found := false
	for _, issue := range health.Issues {
		if issue == "warp_unavailable" {
			found = true
		}
	}
	if !found {
		t.Fatal("missing warp_unavailable health issue")
	}
	t.Logf("local health HTTP=%d ready=%v warp=%s", resp.StatusCode, health.Ready, health.Warp.Status)
}

func TestWARPUnavailableRetryHeaderAcrossProtocols(t *testing.T) {
	for _, protocol := range []wire.Protocol{wire.Chat, wire.Responses, wire.Anthropic, wire.SystemOne} {
		t.Run(string(protocol), func(t *testing.T) {
			rr := httptest.NewRecorder()
			writeWARPUnavailable(rr, protocol, cooldownHintForTest{time.Second}, "test-request")
			if rr.Code != 503 || rr.Header().Get("Retry-After") != "1" {
				t.Fatalf("wrong response: %d %v", rr.Code, rr.Header())
			}
			if !json.Valid(rr.Body.Bytes()) {
				t.Fatal("invalid error JSON")
			}
		})
	}
}
