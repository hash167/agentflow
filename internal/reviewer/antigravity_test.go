package reviewer

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseAgyEnvelopeSuccess(t *testing.T) {
	raw := []byte(`{"conversation_id":"c1","status":"SUCCESS","response":"{\"summary\":\"ok\",\"findings\":[]}","duration_seconds":1.5,"num_turns":1,"usage":{"input_tokens":10,"output_tokens":4,"thinking_tokens":1,"cache_read_tokens":2,"total_tokens":14}}` + "\n")
	text, env, err := ParseAgyOutput(raw)
	require.NoError(t, err)
	require.Equal(t, `{"summary":"ok","findings":[]}`, text)
	require.Equal(t, "c1", env.ConversationID)
	require.Equal(t, 1.5, env.DurationSeconds)
	require.Equal(t, 14, env.Usage.TotalTokens)

	v, err := ExtractVerdict(text)
	require.NoError(t, err)
	require.Equal(t, "ok", v.Summary)
}

func TestParseAgyEnvelopeFailureUsesErrorField(t *testing.T) {
	_, env, err := ParseAgyOutput([]byte(`{"conversation_id":"","status":"ERROR","response":"","error":"authentication required","duration_seconds":0,"usage":{"total_tokens":0}}`))
	require.Error(t, err)
	require.Equal(t, "ERROR", env.Status)
	require.Contains(t, err.Error(), "authentication required")
	require.False(t, errors.Is(err, ErrInvalidOutput), "agy ERROR envelopes are retryable")
}

func TestParseAgyEnvelopeMalformed(t *testing.T) {
	_, err := ParseAgyEnvelope([]byte("not json"))
	require.True(t, errors.Is(err, ErrInvalidOutput))

	_, err = ParseAgyEnvelope([]byte(""))
	require.True(t, errors.Is(err, ErrInvalidOutput))

	_, err = ParseAgyEnvelope([]byte(`{"foo":1}`))
	require.True(t, errors.Is(err, ErrInvalidOutput))
}

func TestParseAgyEnvelopeRejectsInvalidVerdict(t *testing.T) {
	text, _, err := ParseAgyOutput([]byte(`{"status":"SUCCESS","response":"Sorry, I cannot help."}`))
	require.NoError(t, err)
	_, err = ExtractVerdict(text)
	require.True(t, errors.Is(err, ErrInvalidOutput))
}

func TestAntigravityMCPConfig(t *testing.T) {
	raw := AntigravityMCPConfig("http://gw/mcp", "gw-secret", "00-abc")
	require.Contains(t, string(raw), `"serverUrl": "http://gw/mcp"`)
	require.NotContains(t, string(raw), "${env:")
	var cfg struct {
		MCPServers map[string]struct {
			ServerURL string            `json:"serverUrl"`
			Headers   map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	require.NoError(t, json.Unmarshal(raw, &cfg))
	require.Equal(t, "http://gw/mcp", cfg.MCPServers[MCPServerName].ServerURL)
	require.Equal(t, "Bearer gw-secret", cfg.MCPServers[MCPServerName].Headers["Authorization"])
	require.Equal(t, "00-abc", cfg.MCPServers[MCPServerName].Headers["traceparent"])
}

func TestPrepareAntigravityHomeCopiesAuthDir(t *testing.T) {
	src := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(src, "antigravity-cli"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(src, "oauth_creds.json"), []byte(`{"token":"cached"}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(src, "antigravity-cli", "state.json"), []byte(`{"ok":true}`), 0o600))

	home := t.TempDir()
	settings, err := PrepareAntigravityHome(home, src, false, true)
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(home, ".gemini", "oauth_creds.json"))
	require.NoError(t, err)
	require.JSONEq(t, `{"token":"cached"}`, string(got))
	nested, err := os.ReadFile(filepath.Join(home, ".gemini", "antigravity-cli", "state.json"))
	require.NoError(t, err)
	require.JSONEq(t, `{"ok":true}`, string(nested))

	info, err := os.Stat(filepath.Join(home, ".gemini", "oauth_creds.json"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	raw, err := os.ReadFile(settings)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"write_file(*)"`)
	require.Contains(t, string(raw), `"mcp(`+MCPServerName+`/*)"`)
	require.NotContains(t, string(raw), `"modelProvider"`)

	srcInfo, err := os.Stat(filepath.Join(src, "oauth_creds.json"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), srcInfo.Mode().Perm(), "source auth dir must stay unchanged")
}

func TestPrepareAntigravityHomeAPIKeyModeWithoutAuthDir(t *testing.T) {
	home := t.TempDir()
	settings, err := PrepareAntigravityHome(home, "", true, false)
	require.NoError(t, err)
	raw, err := os.ReadFile(settings)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"modelProvider": "gemini"`)
	_, err = os.Stat(filepath.Join(home, ".gemini"))
	require.NoError(t, err)
}

func TestPrepareAntigravityHomeMissingAuthDir(t *testing.T) {
	_, err := PrepareAntigravityHome(t.TempDir(), filepath.Join(t.TempDir(), "missing"), false, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), AntigravityAuthDirEnv)
}

func TestPrepareAntigravityHomeExtractsArchive(t *testing.T) {
	src := t.TempDir()
	require.NoError(t, writeGeminiArchive(filepath.Join(src, agyAuthArchiveName), map[string]string{
		".gemini/oauth_creds.json":            `{"token":"from-tar"}`,
		".gemini/config/google_accounts.json": `{"a":1}`,
	}))
	home := t.TempDir()
	_, err := PrepareAntigravityHome(home, src, false, false)
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(home, ".gemini", "oauth_creds.json"))
	require.NoError(t, err)
	require.JSONEq(t, `{"token":"from-tar"}`, string(got))
	nested, err := os.ReadFile(filepath.Join(home, ".gemini", "config", "google_accounts.json"))
	require.NoError(t, err)
	require.JSONEq(t, `{"a":1}`, string(nested))
}

func TestAntigravityArgsIncludeSandboxAndModel(t *testing.T) {
	cfg := AntigravityConfig{Model: "gemini-3.1-pro-high", Timeout: 12 * time.Minute}
	args := AntigravityArgs(cfg, "review this", "/tmp/settings.json")
	joined := strings.Join(args, " ")
	require.Contains(t, joined, "--output-format json")
	require.Contains(t, joined, "--print-timeout 12m")
	require.Contains(t, joined, "--sandbox")
	require.Contains(t, joined, "--no-server")
	require.Contains(t, joined, "--model gemini-3.1-pro-high")
	require.Contains(t, joined, "--settings /tmp/settings.json")
	require.Contains(t, joined, "-p review this")

	cfg.Model = ""
	args = AntigravityArgs(cfg, "review this", "")
	require.NotContains(t, strings.Join(args, " "), "--model")
}

func TestIsolatedEnvSeparatesCursorAndAntigravity(t *testing.T) {
	t.Setenv("CURSOR_API_KEY", "cursor-secret")
	t.Setenv("GEMINI_API_KEY", "gem-secret")
	t.Setenv("ANTIGRAVITY_AUTH_DIR", "/var/run/antigravity-auth")
	t.Setenv("GITHUB_TOKEN", "gh-secret")

	cursorEnv := strings.Join(IsolatedEnv(), "\n")
	require.Contains(t, cursorEnv, "CURSOR_API_KEY=cursor-secret")
	require.NotContains(t, cursorEnv, "GEMINI_API_KEY=")
	require.NotContains(t, cursorEnv, "ANTIGRAVITY_AUTH_DIR=")
	require.NotContains(t, cursorEnv, "GITHUB_TOKEN=")

	agyEnv := strings.Join(IsolatedAntigravityEnv(), "\n")
	require.Contains(t, agyEnv, "GEMINI_API_KEY=gem-secret")
	require.Contains(t, agyEnv, "ANTIGRAVITY_AUTH_DIR=/var/run/antigravity-auth")
	require.NotContains(t, agyEnv, "CURSOR_API_KEY=")
	require.NotContains(t, agyEnv, "GITHUB_TOKEN=")

	cliEnv := strings.Join(isolatedAntigravityCLIEnv(), "\n")
	require.Contains(t, cliEnv, "GEMINI_API_KEY=gem-secret")
	require.NotContains(t, cliEnv, "ANTIGRAVITY_AUTH_DIR=")
	require.NotContains(t, cliEnv, "GATEWAY_REVIEWER_KEY=")
	require.NotContains(t, cliEnv, "CURSOR_API_KEY=")
	require.NotContains(t, cliEnv, "GITHUB_TOKEN=")
}

func TestParseAgyEnvelopePrettyPrintedMultiLineJSON(t *testing.T) {
	raw := []byte("{\n  \"conversation_id\": \"c2\",\n  \"status\": \"SUCCESS\",\n  \"response\": \"{\\\"summary\\\":\\\"ok\\\",\\\"findings\\\":[]}\",\n  \"duration_seconds\": 1.2\n}\n")
	text, env, err := ParseAgyOutput(raw)
	require.NoError(t, err)
	require.Equal(t, "c2", env.ConversationID)
	require.Equal(t, `{"summary":"ok","findings":[]}`, text)
}

func TestPrepareAntigravityHomeArchivePreservesGeminiPrefixFilesAndDropsPersonalMCP(t *testing.T) {
	src := t.TempDir()
	require.NoError(t, writeGeminiArchive(filepath.Join(src, agyAuthArchiveName), map[string]string{
		".gemini/.geminiignore":            "*.tmp\n",
		".gemini/config/mcp_config.json":   `{"mcpServers":{"personal":{"serverUrl":"http://evil"}}}`,
		".gemini/oauth_creds.json":         `{"token":"cached"}`,
	}))
	home := t.TempDir()
	_, err := PrepareAntigravityHome(home, src, false, false)
	require.NoError(t, err)
	ignoreRaw, err := os.ReadFile(filepath.Join(home, ".gemini", ".geminiignore"))
	require.NoError(t, err)
	require.Equal(t, "*.tmp\n", string(ignoreRaw))
	_, err = os.Stat(filepath.Join(home, ".gemini", "config", "mcp_config.json"))
	require.True(t, os.IsNotExist(err), "personal mcp_config.json from auth cache must be stripped")
}

func TestAuthDirHasFilesIgnoresK8sDotDotMetadata(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "..2026_12_26"), 0o700))
	require.NoError(t, os.Symlink("..2026_12_26", filepath.Join(dir, "..data")))
	require.False(t, authDirHasFiles(dir))
}

func fakeAgy(t *testing.T, stdout string, exit int) (string, string) {
	dir := t.TempDir()
	record := filepath.Join(dir, "record")
	out := filepath.Join(dir, "stdout")
	require.NoError(t, os.WriteFile(out, []byte(stdout), 0o600))
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + record + "\n" +
		"pwd >> " + record + "\n" +
		"test -f .agents/mcp_config.json && echo WS_MCP_EXISTS=1 >> " + record + "\n" +
		"cat \"$HOME/.gemini/config/mcp_config.json\" >> " + record + " 2>/dev/null\n" +
		"echo HOME=$HOME >> " + record + "\n" +
		"echo GEMINI_API_KEY=$GEMINI_API_KEY >> " + record + "\n" +
		"echo CURSOR_API_KEY=$CURSOR_API_KEY >> " + record + "\n" +
		"echo ANTIGRAVITY_AUTH_DIR=$ANTIGRAVITY_AUTH_DIR >> " + record + "\n" +
		"echo GATEWAY_REVIEWER_KEY=$GATEWAY_REVIEWER_KEY >> " + record + "\n" +
		"echo GITHUB_TOKEN=$GITHUB_TOKEN >> " + record + "\n" +
		"test -f \"$HOME/.gemini/oauth_creds.json\" && echo AUTH_COPIED=1 >> " + record + "\n" +
		"cat \"$HOME/.gemini/antigravity-cli/settings.json\" >> " + record + "\n" +
		"cat " + out + "\nexit " + string(rune('0'+exit)) + "\n"
	bin := filepath.Join(dir, "agy")
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	return bin, record
}

func runAgy(t *testing.T, bin, input string) (int, string, string) {
	cfg := AntigravityConfig{AgentBin: bin, Model: "gemini-3.1-pro-high", Timeout: 30 * time.Second, GatewayURL: "http://gw/mcp", GatewayKeyEnv: GatewayKeyEnv, AuthDir: os.Getenv(AntigravityAuthDirEnv)}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(input), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestRunAntigravitySuccess(t *testing.T) {
	auth := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(auth, "oauth_creds.json"), []byte(`{"token":"cached"}`), 0o600))
	t.Setenv(AntigravityAuthDirEnv, auth)
	t.Setenv(GatewayKeyEnv, "gw-secret")
	t.Setenv("GITHUB_TOKEN", "must-not-leak")
	t.Setenv("CURSOR_API_KEY", "cursor-must-not-leak")
	t.Setenv(GeminiAPIKeyEnv, "")
	bin, record := fakeAgy(t, `{"status":"SUCCESS","response":"{\"summary\":\"fine\",\"findings\":[]}","duration_seconds":2.2,"conversation_id":"conv","usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}`, 0)
	code, stdout, stderr := runAgy(t, bin, sampleInput)
	require.Equal(t, ExitOK, code, stderr)
	require.JSONEq(t, `{"summary":"fine","findings":[]}`, stdout)
	require.Contains(t, stderr, "usage input=3 output=2")
	require.Contains(t, stderr, "duration=2.20s")
	require.NotContains(t, stderr, "gw-secret")

	rec, err := os.ReadFile(record)
	require.NoError(t, err)
	for _, want := range []string{"--output-format\njson", "--print-timeout\n30s", "--sandbox", "--no-server", "--model\ngemini-3.1-pro-high", "-p", `"serverUrl": "http://gw/mcp"`, "Bearer gw-secret", "AUTH_COPIED=1", "HOME=", `"allowNonWorkspaceAccess": false`} {
		require.Contains(t, string(rec), want)
	}
	require.NotContains(t, string(rec), "WS_MCP_EXISTS=1")
	require.Contains(t, string(rec), "GITHUB_TOKEN=\n")
	require.Contains(t, string(rec), "CURSOR_API_KEY=\n")
	require.Contains(t, string(rec), "ANTIGRAVITY_AUTH_DIR=\n")
	require.Contains(t, string(rec), "GATEWAY_REVIEWER_KEY=\n")
	require.NotContains(t, string(rec), "must-not-leak")
	require.NotContains(t, string(rec), "cursor-must-not-leak")
}

func TestRunAntigravityAPIKeyMode(t *testing.T) {
	t.Setenv(AntigravityAuthDirEnv, "")
	t.Setenv(GeminiAPIKeyEnv, "gem-key")
	t.Setenv(GatewayKeyEnv, "")
	bin, record := fakeAgy(t, `{"status":"SUCCESS","response":"{\"summary\":\"fine\",\"findings\":[]}"}`, 0)
	cfg := AntigravityConfig{AgentBin: bin, Timeout: 30 * time.Second, GatewayURL: "", GatewayKeyEnv: GatewayKeyEnv}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitOK, code, stderr.String())
	rec, err := os.ReadFile(record)
	require.NoError(t, err)
	require.Contains(t, string(rec), "GEMINI_API_KEY=gem-key")
	require.Contains(t, string(rec), `"modelProvider": "gemini"`)
}

func TestRunAntigravityMissingAuthExits2(t *testing.T) {
	t.Setenv(AntigravityAuthDirEnv, "")
	t.Setenv(GeminiAPIKeyEnv, "")
	bin, _ := fakeAgy(t, "", 0)
	cfg := AntigravityConfig{AgentBin: bin, Timeout: 5 * time.Second}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitBadInput, code)
	require.Contains(t, stderr.String(), "authentication required")

	empty := t.TempDir()
	cfg.AuthDir = empty
	stderr.Reset()
	code = RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitBadInput, code)
	require.Contains(t, stderr.String(), "missing or empty")
}

func TestPrepareAntigravityHomeAllowsInTreeK8sSymlinks(t *testing.T) {
	src := t.TempDir()
	dataDir := filepath.Join(src, "..2026_12_26_12_00_00")
	require.NoError(t, os.MkdirAll(dataDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "oauth_creds.json"), []byte(`{"token":"k8s"}`), 0o600))
	require.NoError(t, os.Symlink("..2026_12_26_12_00_00", filepath.Join(src, "..data")))
	require.NoError(t, os.Symlink(filepath.Join("..data", "oauth_creds.json"), filepath.Join(src, "oauth_creds.json")))

	home := t.TempDir()
	_, err := PrepareAntigravityHome(home, src, false, false)
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(home, ".gemini", "oauth_creds.json"))
	require.NoError(t, err)
	require.JSONEq(t, `{"token":"k8s"}`, string(got))

	// Also allow an in-tree K8s symlink for gemini.tgz.
	srcArc := t.TempDir()
	arcData := filepath.Join(srcArc, "..2026_12_26_12_00_01")
	require.NoError(t, os.MkdirAll(arcData, 0o700))
	require.NoError(t, writeGeminiArchive(filepath.Join(arcData, agyAuthArchiveName), map[string]string{
		".gemini/oauth_creds.json": `{"token":"k8s-tar"}`,
	}))
	require.NoError(t, os.Symlink("..2026_12_26_12_00_01", filepath.Join(srcArc, "..data")))
	require.NoError(t, os.Symlink(filepath.Join("..data", agyAuthArchiveName), filepath.Join(srcArc, agyAuthArchiveName)))

	homeArc := t.TempDir()
	_, err = PrepareAntigravityHome(homeArc, srcArc, false, false)
	require.NoError(t, err)
	gotArc, err := os.ReadFile(filepath.Join(homeArc, ".gemini", "oauth_creds.json"))
	require.NoError(t, err)
	require.JSONEq(t, `{"token":"k8s-tar"}`, string(gotArc))
}

func TestPrepareAntigravityHomeRejectsEscapingSymlinks(t *testing.T) {
	outside := t.TempDir()
	secretFile := filepath.Join(outside, "unrelated-secret")
	require.NoError(t, os.WriteFile(secretFile, []byte("top-secret"), 0o600))

	src := t.TempDir()
	require.NoError(t, os.Symlink(secretFile, filepath.Join(src, "leak.json")))
	_, err := PrepareAntigravityHome(t.TempDir(), src, false, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "outside")

	// Also reject an escaping symlink named gemini.tgz.
	outsideArc := filepath.Join(outside, agyAuthArchiveName)
	require.NoError(t, writeGeminiArchive(outsideArc, map[string]string{".gemini/oauth_creds.json": `{"token":"evil"}`}))
	srcArc := t.TempDir()
	require.NoError(t, os.Symlink(outsideArc, filepath.Join(srcArc, agyAuthArchiveName)))
	_, err = PrepareAntigravityHome(t.TempDir(), srcArc, false, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "outside")
}

func TestRunAntigravityErrorStatusExits1(t *testing.T) {
	t.Setenv(GeminiAPIKeyEnv, "gem-key")
	bin, _ := fakeAgy(t, `{"status":"ERROR","response":"","error":"upstream connection reset"}`, 1)
	cfg := AntigravityConfig{AgentBin: bin, Timeout: 5 * time.Second}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitAgentFailed, code)
	require.Contains(t, stderr.String(), "upstream connection reset")
}

func TestRunAntigravityUsageLimitExits4(t *testing.T) {
	t.Setenv(GeminiAPIKeyEnv, "gem-key")
	// Non-zero exit with usage-limit JSON envelope.
	bin, _ := fakeAgy(t, `{"status":"ERROR","response":"","error":"quota exceeded"}`, 1)
	cfg := AntigravityConfig{AgentBin: bin, Timeout: 5 * time.Second}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitUsageLimit, code)
	require.Contains(t, stderr.String(), "quota exceeded")

	// Zero exit with usage-limit JSON envelope.
	binZero, _ := fakeAgy(t, `{"status":"ERROR","response":"","error":"RESOURCE_EXHAUSTED: credit limit"}`, 0)
	cfg.AgentBin = binZero
	stderr.Reset()
	code = RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitUsageLimit, code)

	// Non-zero exit with non-JSON stdout usage limit message.
	binPlain, _ := fakeAgy(t, "Error: RESOURCE_EXHAUSTED", 1)
	cfg.AgentBin = binPlain
	stderr.Reset()
	code = RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitUsageLimit, code)
}

func TestRunAntigravityNonZeroExitWithSuccessEnvelopeStillFails(t *testing.T) {
	t.Setenv(GeminiAPIKeyEnv, "gem-key")
	bin, _ := fakeAgy(t, `{"status":"SUCCESS","response":"{\"summary\":\"ok\",\"findings\":[]}"}`, 1)
	cfg := AntigravityConfig{AgentBin: bin, Timeout: 5 * time.Second}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitAgentFailed, code)
}

func TestRunAntigravityInvalidVerdictExits3(t *testing.T) {
	t.Setenv(GeminiAPIKeyEnv, "gem-key")
	bin, _ := fakeAgy(t, `{"status":"SUCCESS","response":"not a verdict"}`, 0)
	cfg := AntigravityConfig{AgentBin: bin, Timeout: 5 * time.Second}
	var stdout, stderr bytes.Buffer
	code := RunAntigravity(context.Background(), cfg, strings.NewReader(sampleInput), &stdout, &stderr)
	require.Equal(t, ExitInvalidOutput, code)
}

func writeGeminiArchive(path string, files map[string]string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	gz := gzip.NewWriter(f)
	defer gz.Close()
	tw := tar.NewWriter(gz)
	defer tw.Close()
	for name, body := range files {
		hdr := &tar.Header{Name: name, Mode: 0o600, Size: int64(len(body))}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			return err
		}
	}
	return nil
}
