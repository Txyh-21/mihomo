package executor

import (
	"fmt"
	"net/netip"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/sniffer"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/dns"
	"github.com/metacubex/mihomo/rules/provider"
	"github.com/metacubex/mihomo/tunnel"
)

type trackingResolver struct {
	resolver.Resolver
	cleared atomic.Int32
	reset   atomic.Int32
	closed  atomic.Int32
}

func (r *trackingResolver) ClearCache()      { r.cleared.Add(1) }
func (r *trackingResolver) ResetConnection() { r.reset.Add(1) }
func (r *trackingResolver) Close() error     { r.closed.Add(1); return nil }

func makeLargeInlineConfig(prefix string, count int) *config.Config {
	payload := make([]string, count)
	for i := 0; i < count; i++ {
		payload[i] = fmt.Sprintf("%s-domain-%d.example.com", prefix, i)
	}
	rp := provider.NewInlineProvider(prefix+"-rules", P.Domain, payload, nil)
	return &config.Config{
		General: &config.General{
			Mode: tunnel.Rule,
		},
		DNS:        &config.DNS{Enable: false},
		NTP:        &config.NTP{Enable: false},
		Sniffer:    &sniffer.Config{Enable: false},
		Controller: &config.Controller{},
		Experimental: &config.Experimental{},
		Profile:    &config.Profile{},
		TLS:        &config.TLS{},
		IPTables:   &config.IPTables{},
		Proxies:    map[string]C.Proxy{},
		Providers:  map[string]P.ProxyProvider{},
		RuleProviders: map[string]P.RuleProvider{
			rp.Name(): rp,
		},
	}
}

func TestApplyConfigReleasesOldRuleProvidersResolverAndHeap(t *testing.T) {
	t.Cleanup(func() {
		ApplyConfig(makeLargeInlineConfig("cleanup", 1), false)
	})

	// Seed a tracking resolver so we can assert releaseResolver closes it on switch.
	prevResolver := &trackingResolver{}
	resolver.DefaultResolver = prevResolver

	// Also verify dns.Resolvers implements io.Closer (Close method).
	var _ interface{ Close() error } = dns.Resolvers{}

	// Warm up with a large profile.
	firstCfg := makeLargeInlineConfig("subA", 20000)
	firstRP := firstCfg.RuleProviders["subA-rules"]
	ApplyConfig(firstCfg, false)
	if prevResolver.closed.Load() != 1 {
		t.Fatalf("expected old resolver Close() to be called once, got %d", prevResolver.closed.Load())
	}

	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)

	// Switch repeatedly between distinct large inline rule-set profiles.
	var prevRP P.RuleProvider = firstRP
	for i := 0; i < 6; i++ {
		cfg := makeLargeInlineConfig(fmt.Sprintf("sub%d", i), 20000)
		nextRP := cfg.RuleProviders[fmt.Sprintf("sub%d-rules", i)]
		ApplyConfig(cfg, false)
		if prevRP.Count() != 0 {
			t.Fatalf("iteration %d: retired rule provider %s was not closed (count=%d)", i, prevRP.Name(), prevRP.Count())
		}
		if nextRP.Count() != 20000 {
			t.Fatalf("iteration %d: active rule provider %s lost rules (count=%d)", i, nextRP.Name(), nextRP.Count())
		}
		prevRP = nextRP
	}

	// Switch to a tiny profile and ensure heap drops significantly below baseline (single large profile).
	ApplyConfig(makeLargeInlineConfig("tiny", 2), false)
	if prevRP.Count() != 0 {
		t.Fatalf("last retired rule provider %s was not closed (count=%d)", prevRP.Name(), prevRP.Count())
	}

	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc >= baseline.HeapAlloc {
		t.Fatalf("expected HeapAlloc after switching to tiny profile (%d) to drop below large profile baseline (%d)", after.HeapAlloc, baseline.HeapAlloc)
	}
}

type reloadOrderRuleProvider struct {
	P.RuleProvider
	onClose func()
}

func (r *reloadOrderRuleProvider) Close() error {
	if r.onClose != nil {
		r.onClose()
	}
	return nil
}

func TestApplyConfigClosesOldPoolAndProvidersBeforeInstallingNewPool(t *testing.T) {
	t.Cleanup(func() {
		ApplyConfig(makeLargeInlineConfig("cleanup-order", 1), false)
	})

	cfg1 := makeLargeInlineConfig("order-first", 1)
	cfg1.ProxyIPPool = resolver.DefaultProxyIPPoolConfig()
	ApplyConfig(cfg1, false)

	oldPool, ok := resolver.ProxyServerHostResolver.(*resolver.ProxyPoolResolver)
	if !ok || oldPool == nil {
		t.Fatalf("expected initial ProxyPoolResolver to be installed")
	}
	warmIP1 := netip.MustParseAddr("198.51.100.201")
	warmIP2 := netip.MustParseAddr("198.51.100.202")
	oldPool.RecordDialSuccess("carry.example.com", "443", "", warmIP1, 10*time.Millisecond)
	oldPool.RecordDialSuccess("carry.example.com", "443", "", warmIP2, 30*time.Millisecond)

	var closeCalled atomic.Bool
	var oldPoolWasClosed atomic.Bool
	var resolverStillOldPool atomic.Bool
	baseRP := cfg1.RuleProviders["order-first-rules"]
	cfg1.RuleProviders["order-first-rules"] = &reloadOrderRuleProvider{
		RuleProvider: baseRP,
		onClose: func() {
			closeCalled.Store(true)
			oldPoolWasClosed.Store(oldPool.Closed())
			resolverStillOldPool.Store(resolver.ProxyServerHostResolver == oldPool)
		},
	}
	// Install wrapped provider as the active rule provider before triggering reload.
	tunnel.UpdateRules(nil, nil, cfg1.RuleProviders)

	cfg2 := makeLargeInlineConfig("order-second", 1)
	cfg2.ProxyIPPool = resolver.DefaultProxyIPPoolConfig()
	ApplyConfig(cfg2, false)

	if !closeCalled.Load() {
		t.Fatalf("expected retired provider Close() to be called during ApplyConfig")
	}
	if !oldPoolWasClosed.Load() {
		t.Fatalf("expected old ProxyPoolResolver to already be closed when retired providers close")
	}
	if !resolverStillOldPool.Load() {
		t.Fatalf("expected retired providers to close BEFORE new ProxyPoolResolver replaces ProxyServerHostResolver")
	}

	newPool, ok := resolver.ProxyServerHostResolver.(*resolver.ProxyPoolResolver)
	if !ok || newPool == nil || newPool == oldPool {
		t.Fatalf("expected a new ProxyPoolResolver to be installed after ApplyConfig")
	}
	if newPool.Closed() {
		t.Fatalf("expected new ProxyPoolResolver to be active")
	}
	newPool.Close()
	primary, _ := newPool.SelectCandidateWaves("tcp", "carry.example.com", "443", "", nil, nil)
	if len(primary) != 2 || primary[0] != warmIP1 || primary[1] != warmIP2 {
		t.Fatalf("expected warm IPs [%s, %s] to be carried over across reload, got %v", warmIP1, warmIP2, primary)
	}
}

