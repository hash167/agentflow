package upstream

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"agent-gateway/internal/config"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHeaderTransportDoesNotMutateRequest(t *testing.T) {
	var seen string
	tr := &headerTransport{
		headers: map[string]string{"Authorization": "Bearer secret"},
		base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			seen = r.Header.Get("Authorization")
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}),
	}
	req, err := http.NewRequest(http.MethodGet, "http://example.test/mcp", nil)
	require.NoError(t, err)
	_, err = tr.RoundTrip(req)
	require.NoError(t, err)
	require.Equal(t, "Bearer secret", seen)
	require.Empty(t, req.Header.Get("Authorization"), "RoundTrip must not mutate the caller's request")
}

func TestToolsPerUpstreamCacheAndFailureBackoff(t *testing.T) {
	m := NewManager([]config.Upstream{
		{Name: "healthy"},
		{Name: "flaky"},
	})
	var healthyCalls, flakyCalls atomic.Int32
	var flakyFail atomic.Bool
	flakyFail.Store(true)

	m.upstreams["healthy"].listTools = func(context.Context) ([]Tool, error) {
		healthyCalls.Add(1)
		return []Tool{{Upstream: "healthy", Name: "echo"}}, nil
	}
	m.upstreams["flaky"].listTools = func(context.Context) ([]Tool, error) {
		flakyCalls.Add(1)
		if flakyFail.Load() {
			return nil, errors.New("upstream down")
		}
		return []Tool{{Upstream: "flaky", Name: "ping"}}, nil
	}

	// First call: healthy succeeds and caches; flaky fails and enters short backoff.
	tools := m.Tools(context.Background())
	require.Len(t, tools, 1)
	require.Equal(t, "echo", tools[0].Name)
	require.Equal(t, int32(1), healthyCalls.Load())
	require.Equal(t, int32(1), flakyCalls.Load())

	// Immediate second call: neither healthy nor backed-off flaky is re-queried.
	tools = m.Tools(context.Background())
	require.Len(t, tools, 1)
	require.Equal(t, int32(1), healthyCalls.Load(), "healthy upstream must stay cached")
	require.Equal(t, int32(1), flakyCalls.Load(), "failing upstream must stay in short backoff")

	// Once flaky's error backoff expires and it recovers, only flaky is re-queried.
	flakyFail.Store(false)
	m.mu.Lock()
	m.upstreams["flaky"].toolsFetched = time.Now().Add(-toolErrorCacheTTL - time.Second)
	m.mu.Unlock()

	tools = m.Tools(context.Background())
	require.Len(t, tools, 2)
	require.Equal(t, "ping", tools[0].Name)
	require.Equal(t, "echo", tools[1].Name)
	require.Equal(t, int32(1), healthyCalls.Load(), "healthy upstream must still be served from cache")
	require.Equal(t, int32(2), flakyCalls.Load())
}

func TestToolsCachesEmptyToolList(t *testing.T) {
	m := NewManager([]config.Upstream{{Name: "empty"}})
	var calls atomic.Int32
	m.upstreams["empty"].listTools = func(context.Context) ([]Tool, error) {
		calls.Add(1)
		return nil, nil
	}

	require.Empty(t, m.Tools(context.Background()))
	require.Empty(t, m.Tools(context.Background()))
	require.Equal(t, int32(1), calls.Load(), "empty tool list from healthy upstream must be cached")
}
