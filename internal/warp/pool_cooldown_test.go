package warp

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"
)

// Only registration is replaced: tests exercise the real pool code without
// opening a tunnel or contacting Cloudflare/OpenCode.
func cooldownTestPool(t *testing.T) *Pool {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		ctx: ctx, cancel: cancel, size: 2, preload: 1, stack: StackIPv6,
		reserved: make(map[string]bool), cooling: make(map[string]time.Time),
		changed: make(chan struct{}), refillPaused: time.Now().Add(24 * time.Hour),
		newExit: func(context.Context) (*exit, error) {
			return nil, errors.New("test: registration unavailable")
		},
	}
	t.Cleanup(p.Close)
	return p
}

func TestReplacementFailureKeepsLastExitUsable(t *testing.T) {
	p := cooldownTestPool(t)
	old := &exit{id: "rejected", egress: netip.MustParseAddr("2001:db8:1::1"), stack: StackIPv6, penalized: true}
	key := old.egressKey()
	until := time.Now().Add(8 * time.Hour)
	p.cooling[key] = until

	p.replace(old, "HTTP 429")

	if got := p.Snapshot().Active; got != 1 {
		t.Fatalf("empty pool after failed replacement: active=%d; want 1", got)
	}
	if !p.cooling[key].Equal(until) {
		t.Fatal("restore erased the upstream cooldown, so the block would be re-registered")
	}
	if !p.reserved[key] {
		t.Fatal("restored exit left its block unreserved")
	}
	if old.isPenalized() {
		t.Fatal("restored exit is still penalized, so it cannot serve")
	}
}

func TestAcquireCoolingPoolReturnsRetryHintWithoutWaiting(t *testing.T) {
	p := cooldownTestPool(t)
	p.cooling["2001:db8:1::/64"] = time.Now().Add(8 * time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	lease, err := p.Acquire(ctx)
	if lease != nil {
		lease.Release()
		t.Fatal("acquired an exit from an empty cooling pool")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("cooling pool waited for the request deadline instead of reporting unavailability")
	}
	var hint interface{ RetryAfter() time.Duration }
	if !errors.As(err, &hint) || hint.RetryAfter() <= 7*time.Hour {
		t.Fatalf("missing cooldown retry hint: %v", err)
	}
}

func TestLongRetryAfterSurvivesFailedReplacement(t *testing.T) {
	p := cooldownTestPool(t)
	old := &exit{id: "limited", egress: netip.MustParseAddr("2001:db8:2::1"), stack: StackIPv6}
	p.active = []*exit{old}
	p.reserved[old.egressKey()] = true
	before := time.Now()
	p.ReportWithRetryAfter(&Lease{pool: p, exit: old}, 429, nil, 8*time.Hour)
	p.wait.Wait()
	if until := p.cooling[old.egressKey()]; until.Before(before.Add(8 * time.Hour)) {
		t.Fatalf("long upstream Retry-After was lost: %s", until)
	}
	if p.Snapshot().Active != 1 {
		t.Fatal("pool lost its only exit after a failed replacement")
	}
}

func TestCoolingBlockRejectedUntilExpiryThenAcquirable(t *testing.T) {
	p := cooldownTestPool(t)
	p.size = 1
	addr := netip.MustParseAddr("2001:db8:3::1")
	key := (&exit{egress: addr}).egressKey()
	p.cooling[key] = time.Now().Add(time.Hour)
	p.newExit = func(context.Context) (*exit, error) {
		return &exit{id: "local-registration-fixture", egress: addr, stack: StackIPv6}, nil
	}
	if _, err := p.createExit(context.Background()); !errors.Is(err, errDuplicateEgress) {
		t.Fatalf("cooling block admitted before expiry: %v", err)
	}
	// Advance this test's stored deadline, not the host clock or production state.
	p.cooling[key] = time.Now().Add(-time.Second)
	p.refillPaused = time.Time{}
	p.refill()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("did not recover after expiry: %v", err)
	}
	defer lease.Release()
	if lease.EgressKey() != key {
		t.Fatalf("wrong recovered exit: %s", lease.EgressKey())
	}
	if p.Snapshot().Active != 1 {
		t.Fatal("recovered exit not shown as active")
	}
}

func TestHealthyExitStillUsableWhileAnotherBlockCools(t *testing.T) {
	p := cooldownTestPool(t)
	p.cooling["2001:db8:1::/64"] = time.Now().Add(time.Hour)
	good := &exit{id: "healthy", egress: netip.MustParseAddr("2001:db8:4::1"), stack: StackIPv6}
	p.active = []*exit{good}
	lease, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if lease.exit != good {
		t.Fatal("healthy exit was not selected")
	}
}

func TestCanceledRequestDoesNotReceiveCooldownInstead(t *testing.T) {
	p := cooldownTestPool(t)
	p.cooling["2001:db8:1::/64"] = time.Now().Add(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := p.Acquire(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v; want canceled", err)
	}
}

// A default-cooldown exit must not be dropped when its replacement cannot be
// registered and the pool would otherwise be empty: dropping it turns every
// following request into a 503 while a burned /64 is only cooling.
func TestDefaultCooldownExitRestoredWhenReplacementFailsAndPoolEmpty(t *testing.T) {
	p := cooldownTestPool(t)
	old := &exit{id: "cooling", egress: netip.MustParseAddr("2001:db8:5::1"), stack: StackIPv6}
	old.markPenalized()
	key := old.egressKey()
	p.cooling[key] = time.Now().Add(egressCooldown)

	p.replace(old, "HTTP 429")

	snap := p.Snapshot()
	if snap.Active != 1 || old.isPenalized() {
		t.Fatalf("pool lost its only exit: active=%d penalized=%v", snap.Active, old.isPenalized())
	}
	if until, cooling := p.cooling[key]; !cooling || until.Before(time.Now()) {
		t.Fatal("restored exit lost its cooling deadline, so the burned block could be re-registered")
	}
	if !p.reserved[key] {
		t.Fatal("restored exit was not reserved, so a duplicate could be registered")
	}
}
