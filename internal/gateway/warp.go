package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/httpx"
	"opencode2api/internal/identity"
	"opencode2api/internal/models"
	wire "opencode2api/internal/protocol"
	"opencode2api/internal/telemetry"
	"opencode2api/internal/warp"
)

// errWARPUnavailable marks a free-lane attempt that could not acquire a WARP
// exit at all. The client gets a 503 that points at the egress switch instead
// of a generic upstream failure.
var errWARPUnavailable = errors.New("WARP egress is unavailable")

// warpUnavailableMessage is what a client receives when the free lane is
// configured to leave through WARP but no exit could be acquired. It is a 503
// because the request never reached the upstream.
const warpUnavailableMessage = "no WARP exit could carry this free-model request; the upstream was not contacted. Check the WARP switch and this host's UDP access to the Cloudflare endpoint."

func writeWARPUnavailable(w http.ResponseWriter, protocol wire.Protocol, err error, requestID string) {
	message := warpUnavailableMessage
	var hint interface{ RetryAfter() time.Duration }
	if errors.As(err, &hint) {
		if delay := hint.RetryAfter(); delay > 0 {
			seconds := (delay + time.Second - 1) / time.Second
			w.Header().Set("Retry-After", fmt.Sprint(int64(seconds)))
			message = "WARP exits are cooling down; retry after the indicated delay"
		}
	}
	wire.WriteError(w, protocol, http.StatusServiceUnavailable, message, "warp_unavailable", requestID)
}

// usesWARP reports whether this request's egress must bypass proxies. Only
// free models on the anonymous lane and the Zen key tier qualify; the Go plan
// and paid models keep their proxy bindings.
func (g *Gateway) usesWARP(model string, tier config.Tier, anonymous bool) bool {
	return g.warp != nil && g.catalog.IsFreeModel(model) && (anonymous || tier == config.TierZen)
}

// warpUsesBun mirrors inferenceClient for traffic that leaves through WARP:
// free-model traffic to the v1 /zen lane or the v2 /inference origin must look
// like the official Bun runtime. The other lanes use the regular client.
func (g *Gateway) warpUsesBun(baseURL, model string) bool {
	lane := strings.ToLower(strings.TrimRight(strings.TrimSpace(baseURL), "/"))
	return g.catalog.IsFreeModel(model) && (models.IsV1Upstream(baseURL) || strings.HasSuffix(lane, "/inference"))
}

// warpLease is one acquired WARP exit together with the HTTP clients that dial
// through it. Every client is per-attempt: the exit is released as soon as the
// response body is closed, so pooled connections must be closed at the same
// time.
type warpLease struct {
	lease   *warp.Lease
	pool    *warp.Pool
	regular *http.Client
	bun     *http.Client
	useBun  bool
	once    sync.Once
}

func (g *Gateway) newWarpLease(lease *warp.Lease, useBun bool) (*warpLease, error) {
	perf := g.cfg.Performance
	dial := func(ctx context.Context, _, address string) (net.Conn, error) {
		return lease.DialContext(ctx, lease.DialNetwork(), address)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = dial
	transport.ForceAttemptHTTP2 = false
	// A clone of DefaultTransport made after its first dial inherits the
	// configured HTTP/2 ALPN and TLSNextProto map, so the transport negotiates
	// h2 and then hands SETTINGS frames to the HTTP/1.x reader ("malformed HTTP
	// response"). Every WARP attempt must speak HTTP/1.1 over a fresh tunnel,
	// so pin the ALPN and disable the h2 wiring explicitly.
	transport.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	if transport.TLSClientConfig == nil {
		transport.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
	} else {
		tlsCfg := transport.TLSClientConfig.Clone()
		tlsCfg.NextProtos = []string{"http/1.1"}
		transport.TLSClientConfig = tlsCfg
	}
	transport.MaxIdleConns = perf.MaxIdleConns
	transport.MaxIdleConnsPerHost = perf.MaxIdleConnsPerHost
	transport.MaxConnsPerHost = perf.MaxConnsPerHost
	transport.IdleConnTimeout = time.Duration(perf.IdleConnTimeoutSeconds) * time.Second
	// The per-attempt deadline is owned by doInferenceAttempt's timer, not the
	// transport: a request carrying a PDF raises that deadline (see
	// filePartAttemptTimeout) and a transport-level cap would cut it first. The
	// request context and the attempt timer still bound every attempt.
	transport.ResponseHeaderTimeout = 0
	bun, err := httpx.NewBunTransport(httpx.BunOptions{
		DialContext:           dial,
		ConnectTimeout:        time.Duration(perf.ConnectTimeoutSeconds) * time.Second,
		ResponseHeaderTimeout: 0,
		IdleConnTimeout:       transport.IdleConnTimeout,
		MaxIdleConnsPerHost:   perf.MaxIdleConnsPerHost,
	})
	if err != nil {
		return nil, err
	}
	return &warpLease{
		lease:   lease,
		pool:    g.warp,
		regular: &http.Client{Transport: transport},
		bun:     &http.Client{Transport: bun},
		useBun:  useBun,
	}, nil
}

func (l *warpLease) client() *http.Client {
	if l.useBun {
		return l.bun
	}
	return l.regular
}

func (l *warpLease) close() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.bun.CloseIdleConnections()
		l.regular.CloseIdleConnections()
		l.lease.Release()
	})
}

// warpBody ties the lease to the response body. Closing the body (or the
// gateway's drain helpers) releases the exit, and an upstream stream that dies
// mid-body retires the exit that carried it.
type warpBody struct {
	io.ReadCloser
	lease      *warpLease
	diagnostic bool
}

func (b *warpBody) Read(data []byte) (int, error) {
	n, err := b.ReadCloser.Read(data)
	if err != nil && err != io.EOF && !b.diagnostic && !errors.Is(err, context.Canceled) {
		b.lease.pool.Fail(b.lease.lease, "stream read error")
	}
	return n, err
}

func (b *warpBody) Close() error {
	err := b.ReadCloser.Close()
	b.lease.close()
	return err
}

// warpFailReason names the condition that should retire an exit. A stalled
// first token is treated as a tunnel failure: retrying the same userspace
// tunnel would only repeat the stall.
func warpFailReason(err error) string {
	switch {
	case errors.Is(err, errFirstEventTimeout):
		return "first event timeout"
	case errors.Is(err, errAttemptTimeout):
		return "attempt timeout"
	default:
		return "transport error"
	}
}

// doWARPAttempt sends one prepared request through an acquired WARP exit,
// feeds the outcome back into the pool, and returns the response with a body
// that releases the exit when closed. The egress label is returned for
// telemetry ("warp:<public address>").
func (g *Gateway) doWARPAttempt(ctx context.Context, req *http.Request, baseURL, model string, firstEventTimeout time.Duration) (*http.Response, string, error) {
	return g.doWARPAttemptReporting(ctx, req, baseURL, model, firstEventTimeout, g.attemptTimeout, true)
}

// doWARPAttemptReporting is doWARPAttempt with the 429 penalty made optional.
// The anonymous lane passes false for its first attempt so one session-scoped
// 429 does not bench a healthy exit before the identity is rotated.
func (g *Gateway) doWARPAttemptReporting(ctx context.Context, req *http.Request, baseURL, model string, firstEventTimeout, attemptTimeout time.Duration, reportRateLimit bool) (*http.Response, string, error) {
	lease, err := g.warp.Acquire(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		return nil, "", fmt.Errorf("%w: %w", errWARPUnavailable, err)
	}
	owned, err := g.newWarpLease(lease, g.warpUsesBun(baseURL, model))
	if err != nil {
		lease.Release()
		return nil, "", fmt.Errorf("%w: %w", errWARPUnavailable, err)
	}
	label := "warp:" + lease.EgressKey()
	setWarpEgress(ctx, label)
	diagnostic := isDiagnosticRequest(ctx)
	resp, err := doInferenceAttempt(owned.client(), req, firstEventTimeout, attemptTimeout)
	if err != nil {
		if ctx.Err() == nil && !diagnostic {
			g.warp.Fail(lease, warpFailReason(err))
		}
		owned.close()
		return nil, label, err
	}
	if !diagnostic && (resp.StatusCode == http.StatusForbidden || (resp.StatusCode == http.StatusTooManyRequests && reportRateLimit)) {
		body := peekResponseBody(resp)
		var retryAfter time.Duration
		if resp.StatusCode == http.StatusTooManyRequests {
			retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
		}
		g.warp.ReportWithRetryAfter(lease, resp.StatusCode, body, retryAfter)
	}
	resp.Body = &warpBody{ReadCloser: resp.Body, lease: owned, diagnostic: diagnostic}
	return resp, label, nil
}

// setWarpEgress records the exit that actually carries the attempt so request
// logs show the WARP address instead of the unused key proxy binding.
func setWarpEgress(ctx context.Context, label string) {
	if meta := telemetry.MetaFromContext(ctx); meta != nil {
		meta.Proxy = label
	}
}

// warpProxy is a name-only proxyTransport used by telemetry records for WARP
// attempts. The value is never used for dialing or health tracking.
func warpProxy(label string) *proxyTransport {
	if label == "" {
		return nil
	}
	return &proxyTransport{name: label}
}

// A file-part rejection is a property of the upstream node a session identity
// maps to, not of the request. The 2026-12-11 logs show the identical PDF body
// accepted on one node (the model saw the rendered pages) and rejected with
// "file content parts are not supported here" on another, and every request
// that finally rendered the PDF had rotated its session identity at least once
// (the upstream pins a conversation to a node by session; see the affinity
// note in doUpstream). Retrying the same identity therefore keeps reaching the
// same node and burns the attempt budget on it. These bounds draw a new node
// instead.
const (
	// maxFilePartRotations caps the fresh session identities a request with a
	// rejected file part may draw. An accepting node showed up between 1 in 2
	// and 1 in 45 draws on 2026-12-11, so eight draws cover the common case
	// without turning a pathological pool into minutes of retrying.
	maxFilePartRotations = 8
	// maxFilePartAttempts is the attempt budget granted to a request that still
	// carries a PDF, so the rotations above have room to run.
	maxFilePartAttempts = 24
	// filePartAttemptTimeout is the per-attempt deadline for a WARP request that
	// still carries a PDF. A node that accepts the file has to ingest and
	// render every page before it releases response headers. The 2026-12-12
	// session "Membaca file PDF" showed this twice: a 158-page PDF died as
	// `attempt_timeout_headers` at the global 20s bound
	// (performance.attempt_timeout_seconds) — that bound was killing nodes that
	// were still rendering, not nodes that had rejected the file — and a 3.6 MB
	// 10-slide deck only succeeded because the accepting node was allowed ~90s
	// to render it. WARP accepts the file and streams, so a long floor is safe.
	filePartAttemptTimeout = 120 * time.Second
	// filePartStaticAttemptTimeout is the same floor for the static-proxy lane,
	// but shorter. Static exits mostly answer fast (429/400), yet a few hang
	// until the deadline: on 2026-12-12 a WARP outage pushed a 3.6 MB deck onto
	// the static lane and two hung exits each ate the full 120s before the next
	// round found a node that rendered in ~57s. 60s still covers a real render
	// (the same deck finished in ~57s) while turning a hung round over sooner.
	filePartStaticAttemptTimeout = 60 * time.Second
)

// doWarpAnonymousUpstream is the anonymous lane with WARP as its only egress.
// It walks the same two upstream gates (v2 /inference first, v1 /zen second)
// as doAnonymousUpstream, but draws a WARP lease per attempt instead of a
// proxy. The lane breaker still applies; per-proxy cooldowns and the block
// cursor do not, because a block is a property of the WARP exit and rotation
// replaces it.
func (g *Gateway) doWarpAnonymousUpstream(ctx context.Context, route models.Route, bodies map[config.Tier][]byte, ids identity.RequestIDs, attemptOffset int) (response *http.Response, resultErr error, resultAttempts int) {
	if !g.anonymous.AllowAttempt() {
		return nil, errAnonymousLanePaused, 0
	}
	defer g.anonymous.ReleaseProbe()
	rawBody := bodies[config.TierZen]
	if len(rawBody) == 0 {
		return nil, errors.New("no prepared Zen request body"), 0
	}
	protocol := route.ProtocolFor(config.TierZen)
	upstreams := g.anonymousUpstreams()
	prepared := make([][]byte, len(upstreams))
	renames := make([]*wire.ToolRenames, len(upstreams))
	for index, baseURL := range upstreams {
		prepared[index], renames[index] = prepareAnonymousBody(rawBody, protocol, models.IsV1Upstream(baseURL), g.cfg.Upstream.PromptEnvironment)
	}
	// A 429 is scoped to the exit that carried it, so the request keeps
	// rotating exits until the configured attempt budget is spent; only then
	// does the last 429 reach the client.
	isTitle := isTitleGenerationBody(rawBody)
	limit := g.cfg.Retry.MaxAttempts
	if limit < 1 || isTitle {
		// A title request gets one attempt: on failure it is answered locally.
		limit = 1
	}
	// A PDF request only renders on a node that accepts file parts, and the
	// identity rotations below are what reach one. Give it enough attempts for
	// those draws; a plain turn keeps the configured budget.
	hasFilePart := pdfPartCount(bodies) > 0
	if hasFilePart && limit < maxFilePartAttempts {
		limit = maxFilePartAttempts
	}
	firstEventTimeout := time.Duration(g.cfg.Performance.FirstEventTimeoutSeconds) * time.Second
	// A file request renders on the node before it answers, so each attempt
	// gets the longer filePartAttemptTimeout floor; a plain turn keeps the
	// configured attempt timeout.
	attemptTimeout := g.attemptTimeout
	if hasFilePart && attemptTimeout < filePartAttemptTimeout {
		attemptTimeout = filePartAttemptTimeout
	}
	// A file request's failure is dominated by which upstream *node* the exit
	// draws, and most nodes reject file parts. Hunting them one at a time cost
	// the 2026-12-12 deck request ~120s of upload-and-reject before a node
	// accepted. Race a few identities in parallel instead: the first accepting
	// node wins and the rest are cancelled, so the hunt overlaps instead of
	// serialising. Non-file turns keep the sequential path below.
	if hasFilePart && !isTitle {
		return g.doWarpFileRace(ctx, route, upstreams[0], prepared[0], renames[0], protocol, ids, attemptOffset, firstEventTimeout, attemptTimeout, limit)
	}
	var lastResponse *http.Response
	defer func() {
		if lastResponse != nil && lastResponse != response {
			httpx.DrainAndClose(lastResponse.Body)
		}
	}()
	var lastErr error
	blocked, halted := false, false
	attempts := 0
	triedEgresses := make(map[string]bool)
	// A free-tier 429 is scoped to the session identity, so rotating that
	// identity is much cheaper than walking and benching every exit. Rotate
	// once on the first 429 and keep trying exits with the fresh identity;
	// rotating after the whole pool is benched turned one request into up to
	// 40 attempts and several minutes of client "Working".
	identityRotated := false
	// filePartRotations counts the fresh identities drawn for a rejected file
	// part; see the maxFilePartRotations note above.
	filePartRotations := 0
	for attempts < limit {
		if ctx.Err() != nil {
			if lastErr == nil {
				lastErr = ctx.Err()
			}
			break
		}
		leaseBlocked := false
		lastStatus := 0
		for index, baseURL := range upstreams {
			if ctx.Err() != nil {
				break
			}
			setRequestShape(ctx, false, renames[index])
			attempts++
			if meta := telemetry.MetaFromContext(ctx); meta != nil {
				meta.Attempts = attemptOffset + attempts
				meta.Tier = string(config.TierZen)
			}
			bufferRetryResponse(lastResponse)
			req, err := upstreamRequest(ctx, baseURL, protocol, prepared[index], ids, anonymousZenKey)
			if err != nil {
				return nil, err, attempts
			}
			setRequestCredential(ctx, config.TierZen, "anonymous", "anonymous", true, nil)
			started := time.Now()
			resp, egress, err := g.doWARPAttemptReporting(ctx, req, baseURL, route.ID, firstEventTimeout, attemptTimeout, identityRotated)
			duration := time.Since(started)
			lastResponse = replaceRetryResponse(lastResponse, resp)
			if ctx.Err() != nil {
				lastErr = err
				if lastErr == nil && lastResponse == nil {
					lastErr = ctx.Err()
				}
				break
			}
			status := upstreamStatus(resp)
			lastStatus = status
			g.recordUpstreamAttempt(ctx, route, ids, attemptOffset+attempts, "anonymous", "anonymous", true, warpProxy(egress), resp, err, duration)
			if err == nil && status/100 == 2 {
				g.anonymous.NoteSuccess()
				g.logger.Debug("anonymous WARP upstream accepted request", "component", "upstream", "event", "anonymous_attempt_succeeded", "request_id", ids.Request, "attempt", attempts, "tier", config.TierZen, "upstream", config.RedactURL(baseURL), "key_id", "anonymous", "channel", "anonymous", "anonymous", true, "proxy", egress, "status", status, "duration_ms", duration.Milliseconds())
				return resp, nil, attempts
			}
			lastErr = err
			if err != nil {
				if errors.Is(err, errWARPUnavailable) {
					return nil, err, attempts
				}
				g.logger.Debug("anonymous WARP transport attempt failed", "component", "upstream", "event", "anonymous_attempt_transport_failed", "request_id", ids.Request, "attempt", attempts, "tier", config.TierZen, "upstream", config.RedactURL(baseURL), "key_id", "anonymous", "channel", "anonymous", "anonymous", true, "proxy", egress, "duration_ms", duration.Milliseconds(), "error", err)
				// A broken tunnel affects both upstream gates; rotate the exit
				// instead of repeating the request on the same lease.
				break
			}
			if peekNetworkAbuseBlock(resp) {
				lastErr = errFreeTierIPBlocked
				blocked, leaseBlocked = true, true
				g.logger.Warn("free tier blocked the WARP exit; rotating it", "component", "upstream", "event", "free_tier_ip_blocked", "request_id", ids.Request, "attempt", attempts, "tier", config.TierZen, "upstream", config.RedactURL(baseURL), "proxy", egress)
				break
			}
			if isDeterministicClientResponse(status, peekResponseBody(resp)) {
				lastErr = errDeterministicClientRejection
				halted = true
				g.logger.Warn("upstream rejected the request; not trying other upstreams", "component", "upstream", "event", "deterministic_rejection", "request_id", ids.Request, "attempt", attempts, "tier", config.TierZen, "upstream", config.RedactURL(baseURL), "status", status, "duration_ms", duration.Milliseconds())
				break
			}
			if status == http.StatusTooManyRequests {
				if body := peekResponseBody(resp); len(body) > 0 {
					snippet := config.SecretRedactor().String(string(body))
					if len(snippet) > 240 {
						snippet = snippet[:240]
					}
					g.logger.Debug("anonymous WARP 429 body", "component", "upstream", "event", "anonymous_429_body", "request_id", ids.Request, "attempt", attempts, "retry_after", resp.Header.Get("Retry-After"), "snippet", snippet)
				}
				if !identityRotated {
					identityRotated = true
					ids.Session = identity.CanonicalSessionID(identity.RandomID("retry", 16))
					ids.ChildSession = ids.Session
					g.logger.Info("anonymous 429; rotating session identity before trying more exits", "component", "upstream", "event", "anonymous_identity_rotate_early", "request_id", ids.Request, "attempt", attempts, "tier", config.TierZen)
				}
				triedEgresses[strings.TrimPrefix(egress, "warp:")] = true
				if !g.warp.HasUntriedActive(triedEgresses) {
					g.logger.Warn("all active WARP exits exhausted or cooling down; stopping retries", "component", "upstream", "event", "warp_429_exhausted", "request_id", ids.Request, "attempt", attempts)
					break
				}
			}
			// The node that carries this attempt refused the file part. Rotate
			// the session identity so the next exit scan draws a different node
			// instead of repeating the same 400 on the node this identity is
			// pinned to (2026-12-12: before this, a PDF request could burn
			// 10-26 attempts on one rejecting node and then lose its attachment).
			// The response itself is kept, so if every draw fails the client
			// still receives the honest upstream error rather than a silent
			// "attachment not sent" note.
			if isFilePartRejection(resp) && filePartRotations < maxFilePartRotations {
				filePartRotations++
				ids.Session = identity.CanonicalSessionID(identity.RandomID("file", 16))
				ids.ChildSession = ids.Session
				g.logger.Info("file part rejected; rotating session identity to reach a node that renders it", "component", "upstream", "event", "anonymous_identity_rotate_file_part", "request_id", ids.Request, "attempt", attempts, "rotation", filePartRotations, "tier", config.TierZen)
			}
			g.logger.Debug("anonymous WARP upstream returned an error response; trying the next upstream or exit", "component", "upstream", "event", "anonymous_attempt_response_failed", "request_id", ids.Request, "attempt", attempts, "tier", config.TierZen, "upstream", config.RedactURL(baseURL), "key_id", "anonymous", "channel", "anonymous", "anonymous", true, "proxy", egress, "status", status, "duration_ms", duration.Milliseconds())
			if index+1 < len(upstreams) {
				break
			}
		}
		if halted || ctx.Err() != nil {
			break
		}
		if lastStatus == http.StatusTooManyRequests {
			if !g.warp.HasUntriedActive(triedEgresses) {
				break
			}
		}
		if !leaseBlocked && lastStatus != http.StatusTooManyRequests && !isFilePartRejection(lastResponse) {
			if pause, tripped := g.anonymous.NoteFailure(); tripped {
				g.logger.Warn("anonymous lane circuit breaker opened", "component", "upstream", "event", "anonymous_breaker_open", "status", lastStatus, "paused_for", pause.String())
				break
			}
		}
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err(), attempts
	}
	if halted {
		return lastResponse, errDeterministicClientRejection, attempts
	}
	if isTitle {
		if fallback := titleFallback(g.logger, route.ID, rawBody, lastResponse, lastErr); fallback != nil {
			lastResponse = nil
			return fallback, nil, attempts
		}
	}
	if lastResponse != nil {
		if blocked {
			return lastResponse, errFreeTierIPBlocked, attempts
		}
		return lastResponse, nil, attempts
	}
	if blocked {
		return nil, errFreeTierIPBlocked, attempts
	}
	if lastErr == nil {
		lastErr = errWARPUnavailable
	}
	return nil, lastErr, attempts
}

// cancelOnClose releases a per-attempt cancel func when the winning response
// body is finally closed, so a raced attempt's context does not outlive its
// response but also is not cancelled while the stream is still being read.
type cancelOnClose struct {
	io.ReadCloser
	once   sync.Once
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.once.Do(c.cancel)
	return err
}

// doWarpFileRace is the file-part variant of the anonymous WARP lane. The same
// PDF body is accepted by some upstream nodes and rejected with
// "file content parts are not supported here" by others, and the accepting node
// is a draw of the identity the exit lands on. Sequentially hunting it is slow
// (the 2026-12-12 3.6 MB deck spent ~120s on rejected uploads before a node
// accepted), so this fires `filePartRaceWidth` fresh identities at once and
// keeps the first 2xx, cancelling the rest. Attempts keep the longer
// filePartAttemptTimeout so a slow but accepting node is not cut off while it
// renders the pages.
func (g *Gateway) doWarpFileRace(ctx context.Context, route models.Route, baseURL string, body []byte, rename *wire.ToolRenames, protocol wire.Protocol, baseIDs identity.RequestIDs, attemptOffset int, firstEventTimeout, attemptTimeout time.Duration, limit int) (response *http.Response, resultErr error, resultAttempts int) {
	const raceWidth = 3
	attempts := 0
	var lastResponse *http.Response
	var lastErr error
	blocked, halted := false, false
	defer func() {
		if lastResponse != nil && lastResponse != response {
			httpx.DrainAndClose(lastResponse.Body)
		}
	}()
	for attempts < limit {
		if ctx.Err() != nil {
			if lastErr == nil {
				lastErr = ctx.Err()
			}
			break
		}
		k := raceWidth
		if rem := limit - attempts; rem < k {
			k = rem
		}
		// Every raced attempt uses the same upstream gate and tool renames, so
		// apply the shape once here. setRequestShape and setRequestCredential
		// write shared telemetry, which must not happen from the goroutines.
		setRequestShape(ctx, false, rename)
		setRequestCredential(ctx, config.TierZen, "anonymous", "anonymous", true, nil)
		if meta := telemetry.MetaFromContext(ctx); meta != nil {
			meta.Attempts = attemptOffset + attempts + k
			meta.Tier = string(config.TierZen)
		}

		ctxs := make([]context.Context, k)
		cancels := make([]context.CancelFunc, k)
		for i := 0; i < k; i++ {
			ctxs[i], cancels[i] = context.WithCancel(ctx)
		}

		type fileAttempt struct {
			slot      int
			attemptNo int
			ids       identity.RequestIDs
			resp      *http.Response
			err       error
			egress    string
			duration  time.Duration
		}
		ch := make(chan fileAttempt, k)
		var wg sync.WaitGroup
		for i := 0; i < k; i++ {
			attempts++
			slot, no := i, attempts
			id := baseIDs
			// A fresh identity per raced attempt draws a distinct node: the
			// rejection is a property of the node an identity maps to.
			id.Session = identity.CanonicalSessionID(identity.RandomID("file", 16))
			id.ChildSession = id.Session
			// Strip request telemetry from the raced context so the concurrent
			// setWarpEgress writes cannot race; the round records every attempt
			// on the main goroutine instead (see recordUpstreamAttempt below).
			gctx := telemetry.WithRequestMeta(ctxs[i], nil)
			wg.Add(1)
			go func(slot, no int, id identity.RequestIDs, gctx context.Context) {
				defer wg.Done()
				req, err := upstreamRequest(gctx, baseURL, protocol, body, id, anonymousZenKey)
				if err != nil {
					ch <- fileAttempt{slot: slot, attemptNo: no, ids: id, err: err}
					return
				}
				started := time.Now()
				resp, egress, err := g.doWARPAttemptReporting(gctx, req, baseURL, route.ID, firstEventTimeout, attemptTimeout, true)
				ch <- fileAttempt{slot: slot, attemptNo: no, ids: id, resp: resp, err: err, egress: egress, duration: time.Since(started)}
			}(slot, no, id, gctx)
		}

		collected := make([]fileAttempt, 0, k)
		winnerSlot := -1
		for j := 0; j < k; j++ {
			r := <-ch
			collected = append(collected, r)
			if winnerSlot < 0 && r.err == nil && upstreamStatus(r.resp)/100 == 2 {
				winnerSlot = r.slot
				// Cancel the losing attempts right away so a slow reject or
				// render does not hold the round open. The winner's own cancel
				// is deferred to its body close.
				for idx, cancel := range cancels {
					if idx != winnerSlot {
						cancel()
					}
				}
			}
		}
		wg.Wait()

		for _, r := range collected {
			// A losing attempt cancelled because another identity won is not a
			// real model failure; keep it out of the availability stats.
			if r.err != nil && errors.Is(r.err, context.Canceled) {
				continue
			}
			g.recordUpstreamAttempt(ctx, route, r.ids, attemptOffset+r.attemptNo, "anonymous", "anonymous", true, warpProxy(r.egress), r.resp, r.err, r.duration)
		}

		if winnerSlot >= 0 {
			var winner fileAttempt
			for _, r := range collected {
				if r.slot == winnerSlot {
					winner = r
					break
				}
			}
			g.anonymous.NoteSuccess()
			for _, r := range collected {
				if r.resp != nil && r.resp != winner.resp {
					httpx.DrainAndClose(r.resp.Body)
				}
			}
			if lastResponse != nil {
				httpx.DrainAndClose(lastResponse.Body)
				lastResponse = nil
			}
			if winner.resp != nil && winner.resp.Body != nil {
				winner.resp.Body = &cancelOnClose{ReadCloser: winner.resp.Body, cancel: cancels[winnerSlot]}
			} else {
				cancels[winnerSlot]()
			}
			g.logger.Debug("anonymous WARP file race accepted", "component", "upstream", "event", "anonymous_file_race_succeeded", "request_id", baseIDs.Request, "attempt", attempts, "race_width", k, "tier", config.TierZen, "upstream", config.RedactURL(baseURL), "proxy", winner.egress, "status", upstreamStatus(winner.resp), "duration_ms", winner.duration.Milliseconds())
			return winner.resp, nil, attempts
		}

		// No winner this round: keep one representative failure to return
		// honestly if every round fails, drain the rest.
		var rep *http.Response
		roundTransportOnly := true
		for _, r := range collected {
			if r.resp != nil {
				roundTransportOnly = false
				if rep == nil {
					rep = r.resp
				}
				if peekNetworkAbuseBlock(r.resp) {
					blocked = true
				}
				if isDeterministicClientResponse(upstreamStatus(r.resp), peekResponseBody(r.resp)) {
					halted = true
				}
			} else if r.err != nil && !errors.Is(r.err, errWARPUnavailable) {
				roundTransportOnly = false
			}
			if r.err != nil {
				lastErr = r.err
			}
		}
		for _, r := range collected {
			if r.resp != nil && r.resp != rep {
				httpx.DrainAndClose(r.resp.Body)
			}
		}
		for _, cancel := range cancels {
			cancel()
		}
		if rep != nil {
			if lastResponse != nil && lastResponse != rep {
				httpx.DrainAndClose(lastResponse.Body)
			}
			lastResponse = rep
		}
		if halted || ctx.Err() != nil {
			break
		}
		if roundTransportOnly {
			if lastErr == nil {
				lastErr = errWARPUnavailable
			}
			break
		}
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err(), attempts
	}
	if halted {
		return lastResponse, errDeterministicClientRejection, attempts
	}
	if lastResponse != nil {
		if blocked {
			return lastResponse, errFreeTierIPBlocked, attempts
		}
		return lastResponse, nil, attempts
	}
	if blocked {
		return nil, errFreeTierIPBlocked, attempts
	}
	if lastErr == nil {
		lastErr = errWARPUnavailable
	}
	return nil, lastErr, attempts
}

// observeKeyResultWARP is observeKeyResult for a keyed attempt that left

// through WARP: the key still cools on an upstream rejection, but failures of
// the tunnel itself (no exit, dial or first-event failure) are not the key's
// fault and must not cool it.
func (g *Gateway) observeKeyResultWARP(ctx context.Context, nodes *upstreamNodes, node *upstreamNode, resp *http.Response, err error) {
	if isDiagnosticRequest(ctx) {
		return
	}
	status := upstreamStatus(resp)
	if err == nil && status/100 == 2 || isNonRetryableClientResponse(resp, err) {
		nodes.MarkSuccess(node)
		return
	}
	if err != nil && resp == nil {
		// The lease acquisition, dial, or first event failed: the upstream
		// never judged this key. The pool already retired the exit.
		return
	}
	// A 429 or a network-abuse 403 is scoped to the WARP exit, which the pool
	// has just retired; holding it against the key would stop a single-key
	// rotation after the first attempt instead of retrying on a fresh exit.
	if resp != nil && (resp.StatusCode == http.StatusTooManyRequests || peekNetworkAbuseBlock(resp)) {
		return
	}
	nodes.MarkFailure(node, resp, err)
}
