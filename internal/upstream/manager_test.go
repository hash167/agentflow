package upstream

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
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
