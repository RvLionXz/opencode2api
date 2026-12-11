package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"opencode2api/internal/config"
	wire "opencode2api/internal/protocol"
	"opencode2api/internal/warp"
)

func TestStressLocalCoolingHTTP(t *testing.T) {
	runtime.GC()
	beforeG := runtime.NumGoroutine()
	var beforeMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)
	g, err := New(config.Config{Anonymous: true}, nil, nil, &warp.Pool{})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", g.handleHealth)
	mux.HandleFunc("/cooling", func(w http.ResponseWriter, r *http.Request) {
		writeWARPUnavailable(w, wire.Chat, cooldownHintForTest{time.Hour}, "stress-local")
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	transport := &http.Transport{MaxIdleConns: 64, MaxIdleConnsPerHost: 32, MaxConnsPerHost: 32, DisableCompression: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Timeout: 2 * time.Second, Transport: transport}
	wantRetry := strconv.FormatInt(int64(time.Hour/time.Second), 10)
	for _, workers := range []int{2, 8, 32} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			const n = 2000
			samples := make([]time.Duration, n)
			var failures atomic.Int64
			first := make(chan string, 1)
			bad := func(message string) {
				failures.Add(1)
				select {
				case first <- message:
				default:
				}
			}
			start := time.Now()
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func(w int) {
					defer wg.Done()
					for i := w; i < n; i += workers {
						path := "/cooling"
						if i%2 == 0 {
							path = "/healthz"
						}
						began := time.Now()
						resp, err := client.Get(server.URL + path)
						if err != nil {
							samples[i] = time.Since(began)
							bad(err.Error())
							continue
						}
						body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
						resp.Body.Close()
						samples[i] = time.Since(began)
						if err != nil || resp.StatusCode != 503 || !json.Valid(body) {
							bad(fmt.Sprintf("path=%s status=%d err=%v", path, resp.StatusCode, err))
							continue
						}
						if path == "/cooling" {
							if resp.Header.Get("Retry-After") != wantRetry || !strings.Contains(string(body), "warp_unavailable") {
								bad("cooldown response lost retry header or error code")
							}
						} else {
							var health healthResponse
							if err := json.Unmarshal(body, &health); err != nil || health.Ready || health.Warp == nil || health.Warp.Status != "unavailable" {
								bad("empty-pool health reported ready or invalid JSON")
							}
						}
					}
				}(w)
			}
			wg.Wait()
			elapsed := time.Since(start)
			sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
			at := func(q float64) float64 { return float64(samples[int(float64(n-1)*q)]) / float64(time.Millisecond) }
			metric, _ := json.Marshal(map[string]interface{}{"scenario": "local_http_cooling_and_health", "workers": workers, "requests": n, "expected_status": 503, "failures": failures.Load(), "elapsed_ms": float64(elapsed) / float64(time.Millisecond), "rps": float64(n) / elapsed.Seconds(), "p95_ms": at(.95), "p99_ms": at(.99), "max_ms": at(1)})
			t.Log("STRESS_METRIC " + string(metric))
			if failures.Load() != 0 {
				t.Fatalf("bad HTTP responses=%d first=%s", failures.Load(), <-first)
			}
			if samples[int(float64(len(samples)-1)*.95)] > 250*time.Millisecond || samples[int(float64(len(samples)-1)*.99)] > time.Second {
				t.Fatal("local HTTP latency exceeded p95 250ms / p99 1s thresholds")
			}
		})
	}
	transport.CloseIdleConnections()
	server.Close()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > beforeG+4 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	runtime.GC()
	var afterMem runtime.MemStats
	runtime.ReadMemStats(&afterMem)
	afterG := runtime.NumGoroutine()
	metric, _ := json.Marshal(map[string]interface{}{"scenario": "local_http_cleanup", "goroutines_before": beforeG, "goroutines_after": afterG, "heap_before_bytes": beforeMem.HeapAlloc, "heap_after_bytes": afterMem.HeapAlloc, "retained_heap_delta_bytes": int64(afterMem.HeapAlloc) - int64(beforeMem.HeapAlloc)})
	t.Log("STRESS_METRIC " + string(metric))
	if afterG > beforeG+4 {
		t.Fatal("goroutines did not settle after closing HTTP test resources")
	}
	if afterMem.HeapAlloc > beforeMem.HeapAlloc+(64<<20) {
		t.Fatal("retained Go heap exceeded 64MiB allowance")
	}
}
