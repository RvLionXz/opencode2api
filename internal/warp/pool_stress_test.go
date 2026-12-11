package warp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func poolStressMetric(t *testing.T, scenario string, workers int, samples []time.Duration, elapsed time.Duration) {
	t.Helper()
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	at := func(q float64) float64 {
		return float64(samples[int(float64(len(samples)-1)*q)]) / float64(time.Millisecond)
	}
	b, _ := json.Marshal(map[string]interface{}{"scenario": scenario, "workers": workers, "operations": len(samples), "elapsed_ms": float64(elapsed) / float64(time.Millisecond), "p95_ms": at(.95), "p99_ms": at(.99), "max_ms": at(1)})
	t.Log("STRESS_METRIC " + string(b))
	if samples[int(float64(len(samples)-1)*.99)] > 250*time.Millisecond {
		t.Fatal("pool p99 exceeded local 250ms threshold")
	}
}

func poolStressParallel(n, workers int, call func(int)) {
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			for i := w; i < n; i += workers {
				call(i)
			}
		}(w)
	}
	wg.Wait()
}

func TestStressCoolingPoolFailFast(t *testing.T) {
	for _, workers := range []int{2, 8, 32} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			p := cooldownTestPool(t)
			p.cooling["2001:db8:1::/64"] = time.Now().Add(8 * time.Hour)
			var registrations, failures atomic.Int64
			p.newExit = func(context.Context) (*exit, error) {
				registrations.Add(1)
				return nil, errors.New("unexpected registration")
			}
			const n = 5000
			samples := make([]time.Duration, n)
			start := time.Now()
			poolStressParallel(n, workers, func(i int) {
				began := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				lease, err := p.Acquire(ctx)
				cancel()
				samples[i] = time.Since(began)
				var hint interface{ RetryAfter() time.Duration }
				if lease != nil {
					lease.Release()
					failures.Add(1)
				} else if !errors.As(err, &hint) || hint.RetryAfter() < 7*time.Hour {
					failures.Add(1)
				}
			})
			poolStressMetric(t, "cooling_fail_fast", workers, samples, time.Since(start))
			if failures.Load() != 0 || registrations.Load() != 0 {
				t.Fatalf("bad responses=%d unwanted registrations=%d", failures.Load(), registrations.Load())
			}
		})
	}
}

func TestStressHealthyLeaseContention(t *testing.T) {
	for _, workers := range []int{2, 8, 32} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			p := cooldownTestPool(t)
			p.active = []*exit{{id: "healthy-a", egress: netip.MustParseAddr("2001:db8:2::1"), stack: StackIPv6}, {id: "healthy-b", egress: netip.MustParseAddr("2001:db8:3::1"), stack: StackIPv6}}
			const n = 5000
			var failures atomic.Int64
			samples := make([]time.Duration, n)
			start := time.Now()
			poolStressParallel(n, workers, func(i int) {
				began := time.Now()
				lease, err := p.Acquire(context.Background())
				if err != nil {
					failures.Add(1)
				} else {
					lease.Release()
				}
				samples[i] = time.Since(began)
			})
			poolStressMetric(t, "healthy_lease_contention", workers, samples, time.Since(start))
			if failures.Load() != 0 {
				t.Fatalf("failed leases=%d", failures.Load())
			}
			if p.inflight != 0 || p.Snapshot().Standby != 2 {
				t.Fatalf("lease leak: inflight=%d snapshot=%+v", p.inflight, p.Snapshot())
			}
		})
	}
}

func TestStressConcurrentPenaltyStorm(t *testing.T) {
	const rounds, workers = 100, 32
	start := time.Now()
	var totalRegistrations int64
	for round := 0; round < rounds; round++ {
		p := cooldownTestPool(t)
		old := &exit{id: "rejected", egress: netip.MustParseAddr("2001:db8:4::1"), stack: StackIPv6}
		p.active = []*exit{old}
		p.reserved[old.egressKey()] = true
		var registrations atomic.Int64
		p.newExit = func(context.Context) (*exit, error) {
			registrations.Add(1)
			return nil, errors.New("test registration unavailable")
		}
		poolStressParallel(workers, workers, func(int) { p.ReportWithRetryAfter(&Lease{pool: p, exit: old}, 429, nil, 8*time.Hour) })
		p.wait.Wait()
		if p.Snapshot().Active != 1 || old.isPenalized() || p.cooling[old.egressKey()].Before(start.Add(7*time.Hour)) {
			t.Fatalf("round %d lost its last exit or its cooldown", round)
		}
		if got := registrations.Load(); got < 1 || got > workers {
			t.Fatalf("round %d unbounded replacement calls=%d", round, got)
		}
		totalRegistrations += registrations.Load()
		p.Close()
	}
	b, _ := json.Marshal(map[string]interface{}{"scenario": "penalty_storm", "workers": workers, "rounds": rounds, "operations": rounds * workers, "replacement_calls": totalRegistrations, "elapsed_ms": float64(time.Since(start)) / float64(time.Millisecond)})
	t.Log("STRESS_METRIC " + string(b))
}

func TestStressAcquireReleaseDuringClose(t *testing.T) {
	const rounds, workers, each = 100, 32, 8
	start := time.Now()
	for round := 0; round < rounds; round++ {
		p := cooldownTestPool(t)
		p.active = []*exit{{id: "closing-a", egress: netip.MustParseAddr("2001:db8:5::1"), stack: StackIPv6}, {id: "closing-b", egress: netip.MustParseAddr("2001:db8:6::1"), stack: StackIPv6}}
		var bad atomic.Int64
		gate := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers + 1)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				<-gate
				for i := 0; i < each; i++ {
					lease, err := p.Acquire(context.Background())
					if err == nil {
						lease.Release()
					} else if !errors.Is(err, ErrClosed) {
						bad.Add(1)
					}
				}
			}()
		}
		go func() { defer wg.Done(); <-gate; p.Close() }()
		close(gate)
		wg.Wait()
		if bad.Load() != 0 || p.inflight != 0 {
			t.Fatalf("round %d bad errors=%d inflight=%d", round, bad.Load(), p.inflight)
		}
	}
	b, _ := json.Marshal(map[string]interface{}{"scenario": "acquire_release_during_close", "workers": workers, "rounds": rounds, "operations": rounds * workers * each, "elapsed_ms": float64(time.Since(start)) / float64(time.Millisecond)})
	t.Log("STRESS_METRIC " + string(b))
}
