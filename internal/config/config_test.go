package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeGatewayConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gateway.config.json")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

func TestLoadRejectsDuplicateUpstreamNames(t *testing.T) {
	_, err := Load(writeGatewayConfig(t, `{
		"apiKeys": [{"name": "a", "key": "secret-key-1234", "allow": ["*"]}],
		"upstreams": [
			{"name": "dup", "transport": {"type": "stdio", "command": "/bin/true"}},
			{"name": "dup", "transport": {"type": "http", "url": "http://example.test/mcp"}}
		]
	}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "duplicate upstream name")
}

func TestLoadRejectsInvalidPort(t *testing.T) {
	for _, port := range []string{"0", "-1", "70000"} {
		_, err := Load(writeGatewayConfig(t, `{
			"port": `+port+`,
			"apiKeys": [{"name": "a", "key": "secret-key-1234", "allow": ["*"]}],
			"upstreams": [{"name": "demo", "transport": {"type": "stdio", "command": "/bin/true"}}]
		}`))
		require.Error(t, err, "port %s", port)
	}
}
