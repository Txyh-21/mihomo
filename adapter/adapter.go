package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/queue"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/common/xsync"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/http"
)

var (
	UnifiedDelay                = atomic.NewBool(false)
	urlTestRetryDelay           = 250 * time.Millisecond
	fallbackConnectivityTestURL = "https://cp.cloudflare.com/generate_204"
)

const (
	defaultHistoriesNum                  = 10
	urlTestMinRetryBudget                = 1500 * time.Millisecond
	urlTestSplitMinBudget                = 3500 * time.Millisecond
	unifiedDelayMinRemaining             = 1000 * time.Millisecond
	unifiedDelayMaxBudget                = 1500 * time.Millisecond
	backgroundConfirmFailThreshold int32 = 2
	activeLivenessProtectWindow          = 60 * time.Second
	recentTrafficFailWindow              = 2 * time.Minute
)

type internalProxyState struct {
	alive            atomic.Bool
	consecutiveFails atomic.Int32
	history          *queue.Queue[C.DelayHistory]
}

type Proxy struct {
	C.ProxyAdapter
	alive            atomic.Bool
	consecutiveFails atomic.Int32
	lastActiveNano   atomic.Int64
	lastFailNano     atomic.Int64
	history          *queue.Queue[C.DelayHistory]
	extra            xsync.Map[string, *internalProxyState]
}

// MarkActive records a successful real-traffic dial or first write on this proxy.
func (p *Proxy) MarkActive() {
	p.lastActiveNano.Store(time.Now().UnixNano())
}

// MarkDialFailed records a non-canceled real-traffic dial or first-write failure on this proxy.
func (p *Proxy) MarkDialFailed() {
	p.lastFailNano.Store(time.Now().UnixNano())
}

func (p *Proxy) hasHealthyRecentTraffic(now time.Time) bool {
	lastActive := p.lastActiveNano.Load()
	lastFail := p.lastFailNano.Load()
	return lastActive > 0 && lastActive >= lastFail && now.Sub(time.Unix(0, lastActive)) <= activeLivenessProtectWindow
}

func (p *Proxy) hasRecentRealTrafficFailure(now time.Time) bool {
	lastFail := p.lastFailNano.Load()
	lastActive := p.lastActiveNano.Load()
	return lastFail > 0 && lastFail > lastActive && now.Sub(time.Unix(0, lastFail)) <= recentTrafficFailWindow
}

func isIgnoredTrafficErr(ctx context.Context, err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, C.ErrNotSupport) || errors.Is(err, context.Canceled) {
		return true
	}
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return true
	}
	return resolver.IsLocalClosedError(err)
}

func isDefaultGoogleTestURL(rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(parsed.Hostname())
	isGoogleHost := host == "www.gstatic.com" ||
		host == "gstatic.com" ||
		strings.HasSuffix(host, ".gstatic.com") ||
		host == "clients3.google.com" ||
		host == "www.google.com" ||
		host == "google.com"
	return isGoogleHost && strings.Contains(strings.ToLower(parsed.Path), "generate_204")
}

// Adapter implements C.Proxy
func (p *Proxy) Adapter() C.ProxyAdapter {
	return p.ProxyAdapter
}

// AliveForTestUrl implements C.Proxy
func (p *Proxy) AliveForTestUrl(url string) bool {
	if state, ok := p.extra.Load(url); ok {
		return state.alive.Load()
	}

	return p.alive.Load()
}

// DialContext implements C.ProxyAdapter
func (p *Proxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	conn, err := p.ProxyAdapter.DialContext(ctx, metadata)
	if !C.IsURLTestContext(ctx) {
		if err == nil && conn != nil {
			if N.NeedHandshake(conn) {
				conn = callback.NewFirstWriteCallBackConn(conn, func(wErr error) {
					if wErr == nil {
						p.MarkActive()
					} else if !isIgnoredTrafficErr(ctx, wErr) {
						p.MarkDialFailed()
					}
				})
			} else {
				p.MarkActive()
			}
		} else if err != nil && !isIgnoredTrafficErr(ctx, err) {
			p.MarkDialFailed()
		}
	}
	return conn, err
}

// ListenPacketContext implements C.ProxyAdapter
func (p *Proxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	pc, err := p.ProxyAdapter.ListenPacketContext(ctx, metadata)
	return pc, err
}

// DelayHistory implements C.Proxy
func (p *Proxy) DelayHistory() []C.DelayHistory {
	queueM := p.history.Copy()
	histories := []C.DelayHistory{}
	for _, item := range queueM {
		histories = append(histories, item)
	}
	return histories
}

// DelayHistoryForTestUrl implements C.Proxy
func (p *Proxy) DelayHistoryForTestUrl(url string) []C.DelayHistory {
	var queueM []C.DelayHistory

	if state, ok := p.extra.Load(url); ok {
		queueM = state.history.Copy()
	}
	histories := []C.DelayHistory{}
	for _, item := range queueM {
		histories = append(histories, item)
	}
	return histories
}

// ExtraDelayHistories return all delay histories for each test URL
// implements C.Proxy
func (p *Proxy) ExtraDelayHistories() map[string]C.ProxyState {
	histories := map[string]C.ProxyState{}

	p.extra.Range(func(k string, v *internalProxyState) bool {
		testUrl := k
		state := v

		queueM := state.history.Copy()
		var history []C.DelayHistory

		for _, item := range queueM {
			history = append(history, item)
		}

		histories[testUrl] = C.ProxyState{
			Alive:   state.alive.Load(),
			History: history,
		}
		return true
	})
	return histories
}

// LastDelayForTestUrl return last history record of the specified URL. if proxy is not alive, return the max value of uint16.
// implements C.Proxy
func (p *Proxy) LastDelayForTestUrl(url string) (delay uint16) {
	var maxDelay uint16 = 0xffff

	alive := false
	var history C.DelayHistory

	if state, ok := p.extra.Load(url); ok {
		alive = state.alive.Load()
		history = state.history.Last()
	}

	if !alive || history.Delay == 0 {
		return maxDelay
	}
	return history.Delay
}

// MarshalJSON implements C.ProxyAdapter
func (p *Proxy) MarshalJSON() ([]byte, error) {
	inner, err := p.ProxyAdapter.MarshalJSON()
	if err != nil {
		return inner, err
	}

	mapping := map[string]any{}
	_ = json.Unmarshal(inner, &mapping)
	mapping["history"] = p.DelayHistory()
	mapping["extra"] = p.ExtraDelayHistories()
	mapping["alive"] = p.alive.Load()
	mapping["name"] = p.Name()
	mapping["udp"] = p.SupportUDP()
	mapping["uot"] = p.SupportUOT()

	proxyInfo := p.ProxyInfo()
	mapping["xudp"] = proxyInfo.XUDP
	mapping["tfo"] = proxyInfo.TFO
	mapping["mptcp"] = proxyInfo.MPTCP
	mapping["smux"] = proxyInfo.SMUX
	mapping["interface"] = proxyInfo.Interface
	mapping["routing-mark"] = proxyInfo.RoutingMark
	mapping["provider-name"] = proxyInfo.ProviderName
	mapping["dialer-proxy"] = proxyInfo.DialerProxy

	return json.Marshal(mapping)
}

func (p *Proxy) urlTestOnce(ctx context.Context, rawURL string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	unifiedDelay := UnifiedDelay.Load()

	addr, err := urlToMetadata(rawURL)
	if err != nil {
		return 0, err
	}

	dialCtx := C.WithURLTestContext(ctx)

	start := time.Now()
	instance, err := p.DialContext(dialCtx, &addr)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = instance.Close()
	}()

	req, err := http.NewRequest(http.MethodHead, rawURL, nil)
	if err != nil {
		return 0, err
	}
	req = req.WithContext(dialCtx)

	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return 0, err
	}

	transport := &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return instance, nil
		},
		// from http.DefaultTransport
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       tlsConfig,
	}

	client := http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	defer client.CloseIdleConnections()

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	firstElapsed := time.Since(start)
	_ = resp.Body.Close()

	if len(expectedStatus) > 0 && !expectedStatus.Check(uint16(resp.StatusCode)) {
		return 0, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	elapsed := firstElapsed

	if unifiedDelay {
		canSecond := true
		subTimeout := unifiedDelayMaxBudget
		if deadline, ok := ctx.Deadline(); ok {
			rem := time.Until(deadline)
			if rem < unifiedDelayMinRemaining {
				canSecond = false
			} else if rem/2 < subTimeout {
				subTimeout = rem / 2
			}
		}

		if canSecond {
			second := time.Now()
			subCtx, subCancel := context.WithTimeout(dialCtx, subTimeout)
			secondResp, ignoredErr := client.Do(req.WithContext(subCtx))
			subCancel()
			if ignoredErr == nil {
				secondStatus := uint16(secondResp.StatusCode)
				_ = secondResp.Body.Close()
				if len(expectedStatus) == 0 || expectedStatus.Check(secondStatus) {
					elapsed = time.Since(second)
				}
			} else {
				if strings.HasPrefix(rawURL, "http://") {
					log.Errorln("%s failed to get the second response from %s: %v", p.Name(), rawURL, ignoredErr)
					log.Warnln("It is recommended to use HTTPS for provider.health-check.url and group.url to ensure better reliability. Due to some proxy providers hijacking test addresses and not being compatible with repeated HEAD requests, using HTTP may result in failed tests.")
				}
			}
		}
	}

	ms := elapsed / time.Millisecond
	if ms <= 0 {
		// a zero delay means a failed test to callers, so report a test
		// that completed in under a millisecond as 1 ms
		return 1, nil
	}
	if ms > 0xffff {
		return 0xffff, nil
	}
	return uint16(ms), nil
}

// URLTest get the delay for the specified URL
// implements C.Proxy
func (p *Proxy) URLTest(ctx context.Context, rawURL string, expectedStatus utils.IntRanges[uint16]) (t uint16, err error) {
	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		if rem := time.Until(deadline); rem >= urlTestSplitMinBudget {
			attempt1Timeout := rem * 60 / 100
			a1Ctx, a1Cancel := context.WithTimeout(ctx, attempt1Timeout)
			t, err = p.urlTestOnce(a1Ctx, rawURL, expectedStatus)
			a1Cancel()
		} else {
			t, err = p.urlTestOnce(ctx, rawURL, expectedStatus)
		}
	} else {
		t, err = p.urlTestOnce(ctx, rawURL, expectedStatus)
	}

	if err != nil && !errors.Is(ctx.Err(), context.Canceled) && !errors.Is(err, context.Canceled) {
		canRetry := true
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
			canRetry = time.Until(deadline) >= urlTestMinRetryBudget+urlTestRetryDelay
		}
		if canRetry {
			timer := time.NewTimer(urlTestRetryDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
			if ctx.Err() == nil {
				retryURL := rawURL
				if isDefaultGoogleTestURL(rawURL) && (len(expectedStatus) == 0 || expectedStatus.Check(204)) {
					retryURL = fallbackConnectivityTestURL
				}
				t2, err2 := p.urlTestOnce(ctx, retryURL, expectedStatus)
				if err2 == nil {
					t, err = t2, nil
				} else {
					err = err2
				}
			}
		}
	}

	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return 0, err
	}

	state, _ := p.extra.LoadOrStoreFn(rawURL, func() *internalProxyState {
		return &internalProxyState{
			history: queue.New[C.DelayHistory](defaultHistoriesNum),
			alive:   atomic.NewBool(true),
		}
	})

	now := time.Now()
	if err == nil {
		p.consecutiveFails.Store(0)
		state.consecutiveFails.Store(0)
		p.alive.Store(true)
		state.alive.Store(true)

		record := C.DelayHistory{Time: now, Delay: t}
		p.history.Put(record)
		if p.history.Len() > defaultHistoriesNum {
			p.history.Pop()
		}
		state.history.Put(record)
		if state.history.Len() > defaultHistoriesNum {
			state.history.Pop()
		}
		return t, nil
	}

	if C.IsHealthCheckBackground(ctx) && state.alive.Load() && !p.hasRecentRealTrafficFailure(now) {
		if p.hasHealthyRecentTraffic(now) {
			log.Debugln("HealthCheck failed for %s (%s) but recent real traffic is healthy; keeping alive", p.Name(), rawURL)
			return 0, err
		}
		if state.consecutiveFails.Add(1) < backgroundConfirmFailThreshold {
			log.Debugln("HealthCheck transient failure #%d for %s (%s); keeping alive until confirmed", state.consecutiveFails.Load(), p.Name(), rawURL)
			return 0, err
		}
	}

	state.consecutiveFails.Store(backgroundConfirmFailThreshold)
	p.consecutiveFails.Store(backgroundConfirmFailThreshold)
	p.alive.Store(false)
	state.alive.Store(false)

	record := C.DelayHistory{Time: now, Delay: 0}
	p.history.Put(record)
	if p.history.Len() > defaultHistoriesNum {
		p.history.Pop()
	}
	state.history.Put(record)
	if state.history.Len() > defaultHistoriesNum {
		state.history.Pop()
	}
	return 0, err
}

func NewProxy(adapter C.ProxyAdapter) *Proxy {
	return &Proxy{
		ProxyAdapter: adapter,
		history:      queue.New[C.DelayHistory](defaultHistoriesNum),
		alive:        atomic.NewBool(true),
	}
}

func urlToMetadata(rawURL string) (addr C.Metadata, err error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}

	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "https":
			port = "443"
		case "http":
			port = "80"
		default:
			err = fmt.Errorf("%s scheme not Support", rawURL)
			return
		}
	}

	err = addr.SetRemoteAddress(net.JoinHostPort(u.Hostname(), port))
	return
}
