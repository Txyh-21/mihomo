package route

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outboundgroup"
	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

type expiringDelayStubProxy struct {
	C.Proxy
	name   string
	delay  uint16
	waitFn func(ctx context.Context)
}

func (p *expiringDelayStubProxy) Name() string        { return p.name }
func (p *expiringDelayStubProxy) Type() C.AdapterType { return C.Shadowsocks }
func (p *expiringDelayStubProxy) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	if p.waitFn != nil {
		p.waitFn(ctx)
	}
	return p.delay, nil
}

func TestGetProxyDelayReturns200WhenDelaySucceededDespiteCtxExpired(t *testing.T) {
	p := &expiringDelayStubProxy{
		name:  "slow-ok",
		delay: 120,
		waitFn: func(ctx context.Context) {
			<-ctx.Done()
		},
	}

	req := httptest.NewRequest(http.MethodGet, "/proxies/slow-ok/delay?url=https://example.com&timeout=25", nil)
	req = req.WithContext(context.WithValue(req.Context(), CtxKeyProxy, C.Proxy(p)))
	rec := httptest.NewRecorder()

	getProxyDelay(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200 when URLTest returned valid delay despite ctx expiration, got %d (%s)", rec.Code, rec.Body.String())
	}
	var body map[string]uint16
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if body["delay"] != 120 {
		t.Fatalf("expected delay 120, got %d", body["delay"])
	}
}

type slowGroupMemberProxy struct {
	C.Proxy
	name     string
	active   *atomic.Int32
	peak     *atomic.Int32
	duration time.Duration
}

func (p *slowGroupMemberProxy) Name() string        { return p.name }
func (p *slowGroupMemberProxy) Type() C.AdapterType { return C.Shadowsocks }
func (p *slowGroupMemberProxy) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error) {
	cur := p.active.Add(1)
	defer p.active.Add(-1)
	for {
		old := p.peak.Load()
		if cur <= old || p.peak.CompareAndSwap(old, cur) {
			break
		}
	}
	select {
	case <-time.After(p.duration):
		return 60, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestGetGroupDelayUsesPerProxyTimeoutNotSharedDeadline(t *testing.T) {
	var active, peak atomic.Int32
	proxies := make([]C.Proxy, 16)
	for i := range proxies {
		proxies[i] = &slowGroupMemberProxy{
			name:     fmt.Sprintf("node-%d", i),
			active:   &active,
			peak:     &peak,
			duration: 75 * time.Millisecond,
		}
	}

	hc := provider.NewHealthCheck(proxies, "", 0, 0, false, nil)
	cp, err := provider.NewCompatibleProvider("compat", proxies, hc)
	if err != nil {
		t.Fatalf("NewCompatibleProvider failed: %v", err)
	}
	defer cp.Close()

	sel, err := outboundgroup.NewSelector(
		outboundgroup.GroupCommonOption{Name: "sel"},
		outboundgroup.SelectorOption{},
		proxies[0],
		[]P.ProxyProvider{cp},
	)
	if err != nil {
		t.Fatalf("NewSelector failed: %v", err)
	}

	// With concurrency 8 and 75ms per node, 16 nodes take ~150ms total (> 110ms per-proxy timeout).
	// A shared deadline of 110ms would starve the second wave; per-proxy timeout lets all 16 succeed.
	req := httptest.NewRequest(http.MethodGet, "/group/sel/delay?url=https://example.com&timeout=110", nil)
	req = req.WithContext(context.WithValue(req.Context(), CtxKeyProxy, C.Proxy(adapter.NewProxy(sel))))
	rec := httptest.NewRecorder()

	getGroupDelay(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	var delays map[string]uint16
	if err := json.Unmarshal(rec.Body.Bytes(), &delays); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if len(delays) != len(proxies) {
		t.Fatalf("expected all %d proxies to succeed with per-proxy timeout, got %d", len(proxies), len(delays))
	}
	if peak.Load() > 8 {
		t.Fatalf("expected concurrency <= 8, got %d", peak.Load())
	}
}
