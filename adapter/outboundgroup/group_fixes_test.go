package outboundgroup

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/provider"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type delayStubProxy struct {
	C.Proxy
	name  string
	alive atomic.Bool
	delay atomic.Uint32
}

func newDelayStubProxy(name string, alive bool, delay uint16) *delayStubProxy {
	p := &delayStubProxy{name: name}
	p.alive.Store(alive)
	p.delay.Store(uint32(delay))
	return p
}

func (p *delayStubProxy) Name() string                       { return p.name }
func (p *delayStubProxy) Type() C.AdapterType                { return C.Shadowsocks }
func (p *delayStubProxy) AliveForTestUrl(url string) bool    { return p.alive.Load() }
func (p *delayStubProxy) LastDelayForTestUrl(url string) uint16 { return uint16(p.delay.Load()) }

func TestURLTestToleranceForFirstProxyAndNoUint16Overflow(t *testing.T) {
	p0 := newDelayStubProxy("node-0", true, 100)
	p1 := newDelayStubProxy("node-1", true, 120)

	hc := provider.NewHealthCheck([]C.Proxy{p0, p1}, "", 0, 0, false, nil)
	cp, err := provider.NewCompatibleProvider("compat", []C.Proxy{p0, p1}, hc)
	if err != nil {
		t.Fatalf("NewCompatibleProvider failed: %v", err)
	}
	defer cp.Close()

	u, err := NewURLTest(
		GroupCommonOption{Name: "auto", URL: "http://example.com"},
		URLTestOption{Tolerance: 50},
		p0,
		[]P.ProxyProvider{cp},
	)
	if err != nil {
		t.Fatalf("NewURLTest failed: %v", err)
	}

	// Initial pick: p0 (100ms < 120ms).
	if got := u.Now(); got != "node-0" {
		t.Fatalf("expected node-0, got %s", got)
	}

	// p1 becomes slightly faster (80ms), within 50ms tolerance of p0 (100ms <= 80+50).
	// Previously fastNotExist stayed true for proxies[0], causing immediate flip to node-1!
	p1.delay.Store(80)
	u.fastSingle.Reset()
	if got := u.Now(); got != "node-0" {
		t.Fatalf("expected node-0 kept within tolerance, got %s", got)
	}

	// All delays at 0xffff (untested/max): 0xffff + 50 must NOT overflow uint16 to 49.
	p0.delay.Store(0xffff)
	p1.delay.Store(0xffff)
	u.fastSingle.Reset()
	if got := u.Now(); got != "node-0" {
		t.Fatalf("expected node-0 without uint16 overflow, got %s", got)
	}
}

func TestOutboundGroupSelectedAndFailedTimesRaceFree(t *testing.T) {
	p0 := newDelayStubProxy("node-0", true, 50)
	p1 := newDelayStubProxy("node-1", true, 60)

	hc := provider.NewHealthCheck([]C.Proxy{p0, p1}, "", 0, 0, false, nil)
	cp, err := provider.NewCompatibleProvider("compat", []C.Proxy{p0, p1}, hc)
	if err != nil {
		t.Fatalf("NewCompatibleProvider failed: %v", err)
	}
	defer cp.Close()

	sel, _ := NewSelector(GroupCommonOption{Name: "sel"}, SelectorOption{DefaultSelected: "node-0"}, p0, []P.ProxyProvider{cp})
	fb, _ := NewFallback(GroupCommonOption{Name: "fb"}, FallbackOption{}, p0, []P.ProxyProvider{cp})
	ut, _ := NewURLTest(GroupCommonOption{Name: "ut"}, URLTestOption{Tolerance: 20}, p0, []P.ProxyProvider{cp})

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				sel.ForceSet("node-1")
				_ = sel.Now()
				sel.ForceSet("node-0")

				fb.ForceSet("node-1")
				_ = fb.Now()
				p1.alive.Store(j%2 == 0)
				_ = fb.Now()

				ut.ForceSet("node-1")
				_ = ut.Now()
				_, _ = ut.MarshalJSON()

				ut.onDialFailed(C.Shadowsocks, errors.New("boom"), func() {})
				ut.onDialSuccess()
				ut.healthCheck()
			}
		}()
	}
	wg.Wait()
}

func TestURLTestDefaultTolerance(t *testing.T) {
	p0 := newDelayStubProxy("node-0", true, 200)
	p1 := newDelayStubProxy("node-1", true, 210)
	hc := provider.NewHealthCheck([]C.Proxy{p0, p1}, "", 0, 0, false, nil)
	cp, err := provider.NewCompatibleProvider("compat", []C.Proxy{p0, p1}, hc)
	if err != nil {
		t.Fatalf("NewCompatibleProvider failed: %v", err)
	}
	defer cp.Close()

	ut, err := NewURLTest(GroupCommonOption{Name: "auto", URL: "http://example.com"}, URLTestOption{}, p0, []P.ProxyProvider{cp})
	if err != nil {
		t.Fatalf("NewURLTest failed: %v", err)
	}
	if ut.tolerance != 150 {
		t.Fatalf("expected default tolerance 150, got %d", ut.tolerance)
	}
	if got := ut.Now(); got != "node-0" {
		t.Fatalf("expected node-0, got %s", got)
	}

	// p1 becomes 100ms faster (200 <= 100 + 150): keep node-0.
	p1.delay.Store(100)
	ut.fastSingle.Reset()
	if got := ut.Now(); got != "node-0" {
		t.Fatalf("expected node-0 kept within default 150ms tolerance, got %s", got)
	}

	// p1 becomes 160ms faster (200 > 40 + 150): switch to node-1.
	p1.delay.Store(40)
	ut.fastSingle.Reset()
	if got := ut.Now(); got != "node-1" {
		t.Fatalf("expected switch to node-1 beyond 150ms tolerance, got %s", got)
	}
}

func TestGroupBaseOnDialFailedWindowAndIgnoredErrors(t *testing.T) {
	p0 := newDelayStubProxy("node-0", true, 50)
	hc := provider.NewHealthCheck([]C.Proxy{p0}, "", 0, 0, false, nil)
	cp, err := provider.NewCompatibleProvider("compat", []C.Proxy{p0}, hc)
	if err != nil {
		t.Fatalf("NewCompatibleProvider failed: %v", err)
	}
	defer cp.Close()

	gb := NewGroupBase(GroupBaseOption{
		Name:           "gb",
		Type:           C.URLTest,
		TestTimeout:    5000,
		MaxFailedTimes: 5,
		EmptyFallback:  p0,
		Providers:      []P.ProxyProvider{cp},
	})

	triggered := make(chan struct{}, 4)
	trigger := func() { triggered <- struct{}{} }

	// Ignored errors must not increment failedTimes.
	for i := 0; i < 6; i++ {
		gb.onDialFailed(C.Shadowsocks, context.Canceled, trigger)
		gb.onDialFailed(C.Shadowsocks, net.ErrClosed, trigger)
	}
	time.Sleep(30 * time.Millisecond)
	gb.failedTestMux.Lock()
	if gb.failedTimes != 0 {
		gb.failedTestMux.Unlock()
		t.Fatalf("expected failedTimes=0 after ignored errors, got %d", gb.failedTimes)
	}
	// Seed 4 failures 10s ago (> old 5s testTimeout, < new 30s minFailedResetWindow).
	gb.failedTimes = 4
	gb.failedTime = time.Now().Add(-10 * time.Second)
	gb.failedTestMux.Unlock()

	gb.onDialFailed(C.Shadowsocks, errors.New("remote timeout"), trigger)

	select {
	case <-triggered:
	case <-time.After(time.Second):
		t.Fatal("expected 5th failure within 30s window to trigger health check")
	}

	gb.failedTestMux.Lock()
	if gb.failedTimes != 0 {
		gb.failedTestMux.Unlock()
		t.Fatalf("expected failedTimes reset to 0 after trigger, got %d", gb.failedTimes)
	}
	gb.failedTestMux.Unlock()
}
