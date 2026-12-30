package adapter

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type stubURLTestAdapter struct {
	outbound.Base
	mu     sync.Mutex
	hosts  []string
	dialFn func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error)
	calls  int
}

func newStubURLTestAdapter(name string, dialFn func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error)) *stubURLTestAdapter {
	return &stubURLTestAdapter{
		Base:   *outbound.NewBase(outbound.BaseOption{Name: name, Type: C.Shadowsocks}),
		dialFn: dialFn,
	}
}

func (s *stubURLTestAdapter) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	s.mu.Lock()
	s.calls++
	attempt := s.calls
	if metadata != nil {
		s.hosts = append(s.hosts, metadata.Host)
	}
	s.mu.Unlock()
	conn, err := s.dialFn(ctx, metadata, attempt)
	if err != nil {
		return nil, err
	}
	return outbound.NewConn(conn, s), nil
}

func (s *stubURLTestAdapter) recordedHosts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.hosts...)
}

func serveHTTPResponses(serverConn net.Conn, handler func(reqNum int) (status int, delay time.Duration, hang bool)) {
	go func() {
		defer func() { _ = serverConn.Close() }()
		reader := bufio.NewReader(serverConn)
		for i := 1; ; i++ {
			// Read HTTP request headers until blank line.
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					return
				}
				if line == "\r\n" || line == "\n" {
					break
				}
			}
			status, delay, hang := handler(i)
			if hang {
				<-time.After(5 * time.Second)
				return
			}
			if delay > 0 {
				time.Sleep(delay)
			}
			resp := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n", status, statusText(status))
			if _, err := serverConn.Write([]byte(resp)); err != nil {
				return
			}
		}
	}()
}

func statusText(code int) string {
	switch code {
	case 200:
		return "OK"
	case 204:
		return "No Content"
	case 302:
		return "Found"
	default:
		return "Status"
	}
}

func TestURLTestUnifiedDelayDoesNotCauseFalse504OrInflateDelay(t *testing.T) {
	prevUnified := UnifiedDelay.Swap(true)
	defer UnifiedDelay.Store(prevUnified)

	adapter := newStubURLTestAdapter("unified-node", func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error) {
		clientConn, serverConn := net.Pipe()
		serveHTTPResponses(serverConn, func(reqNum int) (int, time.Duration, bool) {
			if reqNum == 1 {
				return 204, 20 * time.Millisecond, false
			}
			return 204, 0, true
		})
		return clientConn, nil
	})
	p := NewProxy(adapter)

	ctx, cancel := context.WithTimeout(context.Background(), 2200*time.Millisecond)
	defer cancel()

	delay, err := p.URLTest(ctx, "http://example.com/generate_204", nil)
	require.NoError(t, err)
	require.Greater(t, delay, uint16(0))
	require.Less(t, delay, uint16(800))
	require.NoError(t, ctx.Err(), "2nd HEAD must stay inside its bounded sub-context and not expire outer ctx")
	require.True(t, p.AliveForTestUrl("http://example.com/generate_204"))
}

func TestURLTestUnexpectedStatusMarksDeadNotFalseAlive(t *testing.T) {
	prevRetry := urlTestRetryDelay
	urlTestRetryDelay = 5 * time.Millisecond
	defer func() { urlTestRetryDelay = prevRetry }()

	adapter := newStubURLTestAdapter("hijack-node", func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error) {
		clientConn, serverConn := net.Pipe()
		serveHTTPResponses(serverConn, func(reqNum int) (int, time.Duration, bool) {
			return 302, 0, false
		})
		return clientConn, nil
	})
	p := NewProxy(adapter)

	expected, err := utils.NewUnsignedRanges[uint16]("204")
	require.NoError(t, err)

	testURL := "http://example.com/custom_204"
	delay, err := p.URLTest(context.Background(), testURL, expected)
	require.Error(t, err)
	require.Equal(t, uint16(0), delay)
	require.False(t, p.AliveForTestUrl(testURL))
	require.False(t, p.alive.Load(), "outer proxy alive must be false on status mismatch")
}

func TestURLTestRetriesTransientFailureAndUsesFallbackURLForDefaultGoogleURL(t *testing.T) {
	prevRetry := urlTestRetryDelay
	prevFallback := fallbackConnectivityTestURL
	urlTestRetryDelay = 5 * time.Millisecond
	fallbackConnectivityTestURL = "http://fallback.test/generate_204"
	defer func() {
		urlTestRetryDelay = prevRetry
		fallbackConnectivityTestURL = prevFallback
	}()

	t.Run("default google url retries with fallback url", func(t *testing.T) {
		adapter := newStubURLTestAdapter("google-retry", func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error) {
			if attempt == 1 {
				return nil, errors.New("transient dial failure")
			}
			clientConn, serverConn := net.Pipe()
			serveHTTPResponses(serverConn, func(reqNum int) (int, time.Duration, bool) {
				return 204, 0, false
			})
			return clientConn, nil
		})
		p := NewProxy(adapter)

		origURL := "http://www.gstatic.com/generate_204"
		delay, err := p.URLTest(context.Background(), origURL, nil)
		require.NoError(t, err)
		require.Greater(t, delay, uint16(0))
		require.True(t, p.AliveForTestUrl(origURL))
		require.Equal(t, []string{"www.gstatic.com", "fallback.test"}, adapter.recordedHosts())
	})

	t.Run("custom url retries strictly with same url", func(t *testing.T) {
		adapter := newStubURLTestAdapter("custom-retry", func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error) {
			if attempt == 1 {
				return nil, errors.New("transient dial failure")
			}
			clientConn, serverConn := net.Pipe()
			serveHTTPResponses(serverConn, func(reqNum int) (int, time.Duration, bool) {
				return 204, 0, false
			})
			return clientConn, nil
		})
		p := NewProxy(adapter)

		origURL := "http://custom.example.com/generate_204"
		delay, err := p.URLTest(context.Background(), origURL, nil)
		require.NoError(t, err)
		require.Greater(t, delay, uint16(0))
		require.Equal(t, []string{"custom.example.com", "custom.example.com"}, adapter.recordedHosts())
	})
}

func TestURLTestBackgroundHysteresisAndRecentTrafficProtection(t *testing.T) {
	prevRetry := urlTestRetryDelay
	urlTestRetryDelay = 5 * time.Millisecond
	defer func() { urlTestRetryDelay = prevRetry }()

	testURL := "http://example.com/check"
	failAdapter := newStubURLTestAdapter("flaky-node", func(ctx context.Context, metadata *C.Metadata, attempt int) (net.Conn, error) {
		return nil, errors.New("probe failed")
	})

	t.Run("idle alive node needs 2 consecutive background failures", func(t *testing.T) {
		p := NewProxy(failAdapter)
		bgCtx := C.WithHealthCheckBackground(context.Background())

		_, err := p.URLTest(bgCtx, testURL, nil)
		require.Error(t, err)
		require.True(t, p.AliveForTestUrl(testURL), "1st background failure must keep alive")

		_, err = p.URLTest(bgCtx, testURL, nil)
		require.Error(t, err)
		require.False(t, p.AliveForTestUrl(testURL), "2nd consecutive background failure must mark dead")
	})

	t.Run("healthy recent traffic protects alive node during background check", func(t *testing.T) {
		p := NewProxy(failAdapter)
		p.MarkActive()
		bgCtx := C.WithHealthCheckBackground(context.Background())

		_, err := p.URLTest(bgCtx, testURL, nil)
		require.Error(t, err)
		_, err = p.URLTest(bgCtx, testURL, nil)
		require.Error(t, err)
		require.True(t, p.AliveForTestUrl(testURL), "recent healthy real traffic must protect alive node")
	})

	t.Run("recent real traffic failure allows immediate background kill", func(t *testing.T) {
		p := NewProxy(failAdapter)
		p.MarkActive()
		time.Sleep(time.Millisecond)
		p.MarkDialFailed()
		bgCtx := C.WithHealthCheckBackground(context.Background())

		_, err := p.URLTest(bgCtx, testURL, nil)
		require.Error(t, err)
		require.False(t, p.AliveForTestUrl(testURL), "recent real traffic failure should allow immediate kill")
	})

	t.Run("caller canceled context does not mutate alive state", func(t *testing.T) {
		p := NewProxy(failAdapter)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := p.URLTest(ctx, testURL, nil)
		require.Error(t, err)
		require.True(t, p.AliveForTestUrl(testURL))
		require.True(t, p.alive.Load())
		require.Empty(t, p.DelayHistory())
	})
}
