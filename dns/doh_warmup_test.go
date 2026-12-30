package dns

import (
	"context"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mhttp "github.com/metacubex/http"
	C "github.com/metacubex/mihomo/constant"
	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func newTestDoHServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := base64.RawURLEncoding.DecodeString(r.URL.Query().Get("dns"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		req := new(D.Msg)
		if err := req.Unpack(raw); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := new(D.Msg)
		resp.SetReply(req)
		if len(req.Question) > 0 {
			resp.Answer = append(resp.Answer, &D.A{
				Hdr: D.RR_Header{
					Name:   req.Question[0].Name,
					Rrtype: D.TypeA,
					Class:  D.ClassINET,
					Ttl:    60,
				},
				A: net.ParseIP("1.2.3.4"),
			})
		}
		packed, err := resp.Pack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/dns-message")
		_, _ = w.Write(packed)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func TestDoHColdStartWarmupCoalescesConnections(t *testing.T) {
	srv := newTestDoHServer(t)

	client := newDoHClient(srv.URL+"/dns-query", nil, false, map[string]string{
		"skip-cert-verify": "true",
	}, nil, "")
	doh := client.(*dnsOverHTTPS)
	defer doh.Close()

	// Pre-initialize the client entry so we can count underlying TCP dials
	// while keeping the client cold (no connection established yet).
	entry, _, err := doh.getClient(context.Background())
	require.NoError(t, err)
	require.True(t, entry.warmup)

	tr, ok := entry.client.Transport.(*mhttp.Transport)
	require.True(t, ok)

	var dialCount atomic.Int32
	origDial := tr.DialContext
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialCount.Add(1)
		// Hold the dial briefly so all concurrent callers arrive while cold.
		time.Sleep(30 * time.Millisecond)
		return origDial(ctx, network, addr)
	}

	const n = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			m := new(D.Msg)
			m.SetQuestion(D.Fqdn("pool.example.com"), D.TypeA)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, exErr := doh.ExchangeContext(ctx, m)
			if exErr != nil {
				errs[idx] = exErr
				return
			}
			if resp == nil || len(resp.Answer) != 1 {
				errs[idx] = errors.New("unexpected empty DNS answer")
			}
		}(i)
	}

	close(start)
	wg.Wait()

	for i, exErr := range errs {
		require.NoErrorf(t, exErr, "request %d failed", i)
	}
	require.Equal(t, int32(1), dialCount.Load(), "cold-start HTTPS/H2 DoH queries should share a single dialed connection")
}

func TestDoHResetClientSkipsStaleEntry(t *testing.T) {
	srv := newTestDoHServer(t)

	client := newDoHClient(srv.URL+"/dns-query", nil, false, map[string]string{
		"skip-cert-verify": "true",
	}, nil, "")
	doh := client.(*dnsOverHTTPS)
	defer doh.Close()

	first, _, err := doh.getClient(context.Background())
	require.NoError(t, err)

	// Simulate two concurrent failures on the same stale entry.
	second, err := doh.resetClient(context.Background(), first, errors.New("boom 1"))
	require.NoError(t, err)
	require.NotSame(t, first, second)

	third, err := doh.resetClient(context.Background(), first, errors.New("boom 2"))
	require.NoError(t, err)
	require.Same(t, second, third, "stale failed entry must not tear down a freshly replaced client")
}

func TestDoHCloseUnblocksWarmupWaiters(t *testing.T) {
	doh := newDoHClient("https://127.0.0.1:1/dns-query", nil, false, map[string]string{
		"skip-cert-verify": "true",
	}, nil, "").(*dnsOverHTTPS)
	doh.httpVersions = []C.HTTPVersion{C.HTTPVersion11, C.HTTPVersion2}

	entry, _, err := doh.getClient(context.Background())
	require.NoError(t, err)
	require.True(t, entry.warmup)

	// Claim leadership without calling markReady so followers block on entry.ready.
	require.True(t, entry.started.CompareAndSwap(false, true))

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		m := new(D.Msg)
		m.SetQuestion(D.Fqdn("waiter.example.com"), D.TypeA)
		_, exErr := doh.exchangeHTTPS(ctx, entry, m)
		done <- exErr
	}()

	time.Sleep(15 * time.Millisecond)
	require.NoError(t, doh.Close())

	select {
	case exErr := <-done:
		require.ErrorIs(t, exErr, net.ErrClosed)
	case <-time.After(time.Second):
		t.Fatal("Close() did not unblock warmup waiter")
	}
}

func TestDoHWarmupFollowerSwitchesToReplacementClient(t *testing.T) {
	srv := newTestDoHServer(t)

	doh := newDoHClient(srv.URL+"/dns-query", nil, false, map[string]string{
		"skip-cert-verify": "true",
	}, nil, "").(*dnsOverHTTPS)
	defer doh.Close()

	stale, _, err := doh.getClient(context.Background())
	require.NoError(t, err)
	require.True(t, stale.warmup)

	// Simulate leader in flight on stale entry while follower waits on stale.ready.
	require.True(t, stale.started.CompareAndSwap(false, true))

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		m := new(D.Msg)
		m.SetQuestion(D.Fqdn("handoff.example.com"), D.TypeA)
		resp, exErr := doh.exchangeHTTPS(ctx, stale, m)
		if exErr != nil {
			done <- exErr
			return
		}
		if resp == nil || len(resp.Answer) != 1 {
			done <- errors.New("expected non-empty DNS answer")
			return
		}
		done <- nil
	}()

	time.Sleep(15 * time.Millisecond)
	// Leader fails and replaces stale entry via resetClient; waiting follower must
	// transparently switch to the new client and succeed instead of hitting the closed transport.
	replacement, err := doh.resetClient(context.Background(), stale, errors.New("transient leader failure"))
	require.NoError(t, err)
	require.NotSame(t, stale, replacement)

	select {
	case exErr := <-done:
		require.NoError(t, exErr)
	case <-time.After(5 * time.Second):
		t.Fatal("follower did not complete via replacement client")
	}
}
