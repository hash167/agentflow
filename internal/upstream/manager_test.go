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

func TestToolsCallerCancellationDoesNotPoisonCache(t *testing.T) {
	m := NewManager([]config.Upstream{{Name: "svc"}})
	var calls atomic.Int32
	m.upstreams["svc"].listTools = func(ctx context.Context) ([]Tool, error) {
		calls.Add(1)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return []Tool{{Upstream: "svc", Name: "ok"}}, nil
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.Empty(t, m.Tools(canceled))
	require.Equal(t, int32(1), calls.Load())

	// Subsequent live caller must not be blocked by error backoff from the canceled caller.
	tools := m.Tools(context.Background())
	require.Len(t, tools, 1)
	require.Equal(t, "ok", tools[0].Name)
	require.Equal(t, int32(2), calls.Load())
}

func TestToolsStaleConcurrentFailureDoesNotOverwriteSuccess(t *testing.T) {
	m := NewManager([]config.Upstream{{Name: "svc"}})
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var calls atomic.Int32

	m.upstreams["svc"].listTools = func(context.Context) ([]Tool, error) {
		n := calls.Add(1)
		if n == 1 {
			close(slowStarted)
			<-releaseSlow
			return nil, errors.New("stale slow failure")
		}
		return []Tool{{Upstream: "svc", Name: "fresh"}}, nil
	}

	slowDone := make(chan []Tool, 1)
	go func() {
		slowDone <- m.Tools(context.Background())
	}()
	<-slowStarted

	// Concurrent fast call succeeds while the slow call is still in flight.
	fastTools := m.Tools(context.Background())
	require.Len(t, fastTools, 1)
	require.Equal(t, "fresh", fastTools[0].Name)

	// Slow call now fails after fast call already updated the cache.
	close(releaseSlow)
	slowTools := <-slowDone
	require.Len(t, slowTools, 1)
	require.Equal(t, "fresh", slowTools[0].Name)

	// Cache must remain healthy (not poisoned by the stale failure).
	m.mu.Lock()
	failed := m.upstreams["svc"].toolsFailed
	m.mu.Unlock()
	require.False(t, failed, "stale failure must not mark upstream as failed")

	nextTools := m.Tools(context.Background())
	require.Len(t, nextTools, 1)
	require.Equal(t, "fresh", nextTools[0].Name)
	require.Equal(t, int32(2), calls.Load(), "healthy cached result must still be served")
}

func TestToolsServesLastKnownGoodDuringTransientFailureBackoff(t *testing.T) {
	m := NewManager([]config.Upstream{{Name: "svc"}})
	var fail atomic.Bool
	var calls atomic.Int32
	m.upstreams["svc"].listTools = func(context.Context) ([]Tool, error) {
		calls.Add(1)
		if fail.Load() {
			return nil, errors.New("temporary blip")
		}
		return []Tool{{Upstream: "svc", Name: "steady"}}, nil
	}

	tools := m.Tools(context.Background())
	require.Len(t, tools, 1)
	require.Equal(t, "steady", tools[0].Name)

	// Expire healthy TTL and inject a transient error.
	fail.Store(true)
	m.mu.Lock()
	m.upstreams["svc"].toolsFetched = time.Now().Add(-toolCacheTTL - time.Second)
	m.mu.Unlock()

	// Both the failing call and calls during backoff keep serving last-known-good tools.
	tools = m.Tools(context.Background())
	require.Len(t, tools, 1)
	require.Equal(t, "steady", tools[0].Name)
	tools = m.Tools(context.Background())
	require.Len(t, tools, 1)
	require.Equal(t, "steady", tools[0].Name)
	require.Equal(t, int32(2), calls.Load(), "should stay in backoff without re-hitting upstream")
}

func TestToolsConcurrentSuccessClearsPriorFailure(t *testing.T) {
	m := NewManager([]config.Upstream{{Name: "svc"}})
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var calls atomic.Int32

	m.upstreams["svc"].listTools = func(context.Context) ([]Tool, error) {
		n := calls.Add(1)
		if n == 1 {
			close(slowStarted)
			<-releaseSlow
			return []Tool{{Upstream: "svc", Name: "live"}}, nil
		}
		return nil, errors.New("concurrent fast failure")
	}

	slowDone := make(chan []Tool, 1)
	go func() {
		slowDone <- m.Tools(context.Background())
	}()
	<-slowStarted

	// Concurrent second call fails first and sets error backoff.
	require.Empty(t, m.Tools(context.Background()))
	m.mu.Lock()
	require.True(t, m.upstreams["svc"].toolsFailed)
	m.mu.Unlock()

	// First call now succeeds and must clear error backoff and populate the cache.
	close(releaseSlow)
	got := <-slowDone
	require.Len(t, got, 1)
	require.Equal(t, "live", got[0].Name)

	m.mu.Lock()
	failed := m.upstreams["svc"].toolsFailed
	m.mu.Unlock()
	require.False(t, failed, "live success must clear error backoff set by concurrent failure")

	// Next caller immediately gets cached tools without re-fetching.
	next := m.Tools(context.Background())
	require.Len(t, next, 1)
	require.Equal(t, "live", next[0].Name)
	require.Equal(t, int32(2), calls.Load())
}
