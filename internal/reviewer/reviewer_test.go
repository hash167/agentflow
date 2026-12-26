package reviewer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExtractVerdictPlain(t *testing.T) {
	v, err := ExtractVerdict(`{"summary":"ok","findings":[]}`)
	require.NoError(t, err)
	require.Equal(t, "ok", v.Summary)
	require.NotNil(t, v.Findings)
}

func TestExtractVerdictFencedWithProse(t *testing.T) {
	text := "Here is my review:\n```json\n{\"summary\":\"bug {braces} in string\",\"findings\":[{\"file\":\"b/a.go\",\"line\":3,\"severity\":\"ERROR\",\"message\":\"x\"}]}\n```\nThanks"
	v, err := ExtractVerdict(text)
	require.NoError(t, err)
	require.Equal(t, "bug {braces} in string", v.Summary)
	require.Equal(t, "a.go", v.Findings[0].File)
	require.Equal(t, "error", v.Findings[0].Severity)
}

func TestExtractVerdictSkipsNonVerdictObjects(t *testing.T) {
	v, err := ExtractVerdict(`{"note":1} then {"summary":"s","findings":null}`)
	require.NoError(t, err)
	require.Equal(t, "s", v.Summary)
	require.Empty(t, v.Findings)
}

func TestExtractVerdictSkipsUnbalancedBrace(t *testing.T) {
	v, err := ExtractVerdict(`prose with a stray { brace then {"summary":"ok","findings":[]}`)
	require.NoError(t, err)
	require.Equal(t, "ok", v.Summary)
}

func TestIsolatedEnvDropsOrchestratorSecrets(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "gh-secret")
	t.Setenv("WEBHOOK_TOKEN", "wh-secret")
	t.Setenv("GITHUB_APP_PRIVATE_KEY", "app-secret")
	t.Setenv("CURSOR_API_KEY", "cursor-key")
	env := IsolatedEnv("CURSOR_REVIEW_MODEL=grok-4.7")
	joined := strings.Join(env, "\n")
	require.NotContains(t, joined, "GITHUB_TOKEN=")
	require.NotContains(t, joined, "WEBHOOK_TOKEN=")
	require.NotContains(t, joined, "GITHUB_APP_PRIVATE_KEY=")
	require.Contains(t, joined, "CURSOR_API_KEY=cursor-key")
	require.Contains(t, joined, "CURSOR_REVIEW_MODEL=grok-4.7")
	t.Setenv("TRACEPARENT", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	env = IsolatedEnv()
	joined = strings.Join(env, "\n")
	require.Contains(t, joined, "TRACEPARENT=")
}

func TestIsolatedEnvPreservesNodeOptions(t *testing.T) {
	t.Setenv("NODE_OPTIONS", "--max-old-space-size=512")
	t.Setenv("GITHUB_TOKEN", "gh-secret")
	t.Setenv("UNRELATED_SECRET", "nope")
	env := IsolatedEnv()
	joined := strings.Join(env, "\n")
	require.Contains(t, joined, "NODE_OPTIONS=--max-old-space-size=512")
	require.NotContains(t, joined, "GITHUB_TOKEN=")
	require.NotContains(t, joined, "UNRELATED_SECRET=")
}

func TestExtractVerdictRejects(t *testing.T) {
	for name, text := range map[string]string{
		"no json":       "I could not review this.",
		"bad severity":  `{"summary":"s","findings":[{"file":"a","severity":"critical","message":"m"}]}`,
		"empty summary": `{"summary":"  ","findings":[]}`,
		"no message":    `{"summary":"s","findings":[{"file":"a","severity":"info","message":""}]}`,
		"negative line": `{"summary":"s","findings":[{"file":"a","line":-1,"severity":"info","message":"m"}]}`,
		"truncated":     `{"summary":"s","findings":[`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ExtractVerdict(text)
			require.Error(t, err)
			require.True(t, errors.Is(err, ErrInvalidOutput))
		})
	}
}

func TestParseCLIOutput(t *testing.T) {
	text, err := ParseCLIOutput([]byte(`{"type":"result","subtype":"success","is_error":false,"result":"{\"summary\":\"x\"}","session_id":"s"}` + "\n"))
	require.NoError(t, err)
	require.Equal(t, `{"summary":"x"}`, text)

	_, err = ParseCLIOutput([]byte(`{"type":"result","is_error":true,"result":"boom"}`))
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrInvalidOutput), "CLI error results are retryable")

	_, err = ParseCLIOutput([]byte("not json"))
	require.True(t, errors.Is(err, ErrInvalidOutput))
}

func TestPromptTemplateHashIsStableAndHasNoDiff(t *testing.T) {
	h1 := PromptTemplateHash()
	h2 := PromptTemplateHash()
	require.Equal(t, h1, h2)
	require.Len(t, h1, 64)
	require.NotContains(t, Prompt(Input{Repo: "{{repo}}", Title: "{{title}}"}, "{{diff_file}}", true), "CURSOR_API_KEY")
}

func TestMCPConfigDoesNotInlineTraceparent(t *testing.T) {
	t.Setenv("TRACEPARENT", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")
	raw := MCPConfig("http://gw/mcp", GatewayKeyEnv)
	require.NotContains(t, string(raw), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	require.Contains(t, string(raw), "${env:TRACEPARENT}")
}

func TestMCPConfigReferencesKeyByName(t *testing.T) {
	t.Setenv(GatewayKeyEnv, "super-secret-value")
	raw := MCPConfig("http://gw/mcp", GatewayKeyEnv)
	require.NotContains(t, string(raw), "super-secret-value")
	var cfg struct {
		MCPServers map[string]struct {
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	require.NoError(t, json.Unmarshal(raw, &cfg))
	require.Equal(t, "http://gw/mcp", cfg.MCPServers[MCPServerName].URL)
	require.Equal(t, "Bearer ${env:GATEWAY_REVIEWER_KEY}", cfg.MCPServers[MCPServerName].Headers["Authorization"])
	require.Equal(t, "${env:TRACEPARENT}", cfg.MCPServers[MCPServerName].Headers["traceparent"])
}

// fakeAgent writes a shell script that records its argv and the workspace
// files, then prints the given CLI stdout.
func fakeAgent(t *testing.T, stdout string, exit int) (string, string) {
	dir := t.TempDir()
	record := filepath.Join(dir, "record")
	out := filepath.Join(dir, "stdout")
	require.NoError(t, os.WriteFile(out, []byte(stdout), 0o600))
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + record + "\n" +
		"cat .cursor/mcp.json >> " + record + " 2>/dev/null\n" +
		"echo HOME=$HOME >> " + record + "\n" +
		"echo GITHUB_TOKEN=$GITHUB_TOKEN >> " + record + "\n" +
		"cat " + out + "\nexit " + string(rune('0'+exit)) + "\n"
	bin := filepath.Join(dir, "agent")
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	return bin, record
}

func runWith(t *testing.T, bin string, input string) (int, string, string) {
	t.Setenv("CURSOR_API_KEY", "test-key")
	t.Setenv(GatewayKeyEnv, "gw-secret")
	cfg := Config{AgentBin: bin, Model: "grok-4.7", Timeout: 30 * time.Second, GatewayURL: "http://gw/mcp", GatewayKeyEnv: GatewayKeyEnv}
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), cfg, strings.NewReader(input), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

const sampleInput = `{"repo":"o/r","prNumber":1,"title":"t","diff":"+++ b/a.go\n@@ -0,0 +1 @@\n+x"}`

func TestRunSuccess(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "must-not-leak")
	bin, record := fakeAgent(t, `{"type":"result","subtype":"success","is_error":false,"result":"`+"```json\\n{\\\"summary\\\":\\\"fine\\\",\\\"findings\\\":[]}\\n```"+`"}`, 0)
	code, stdout, stderr := runWith(t, bin, sampleInput)
	require.Equal(t, ExitOK, code, stderr)
	require.JSONEq(t, `{"summary":"fine","findings":[]}`, stdout)
	require.NotContains(t, stderr, "gw-secret")

	rec, err := os.ReadFile(record)
	require.NoError(t, err)
	for _, want := range []string{"--print", "--output-format\njson", "--model\ngrok-4.7", "--trust", "--disable-auto-update", "--approve-mcps", "--workspace", "${env:GATEWAY_REVIEWER_KEY}", "HOME="} {
		require.Contains(t, string(rec), want)
	}
	require.NotContains(t, string(rec), "gw-secret", "key must not be written to disk")
	require.Contains(t, string(rec), "GITHUB_TOKEN=\n")
	require.NotContains(t, string(rec), "must-not-leak")
}

func TestRunInvalidVerdictExits3(t *testing.T) {
	bin, _ := fakeAgent(t, `{"type":"result","subtype":"success","is_error":false,"result":"Sorry, I cannot help."}`, 0)
	code, stdout, stderr := runWith(t, bin, sampleInput)
	require.Equal(t, ExitInvalidOutput, code)
	require.Empty(t, stdout)
	require.Contains(t, stderr, "invalid reviewer output")
}

func TestRunAgentFailureExits1(t *testing.T) {
	bin, _ := fakeAgent(t, "", 1)
	code, _, _ := runWith(t, bin, sampleInput)
	require.Equal(t, ExitAgentFailed, code)
}

func TestRunUsageLimitOnStderrExits4(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "agent")
	script := "#!/bin/sh\necho 'usage limit reached for claude-opus' >&2\nexit 1\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	code, _, stderr := runWith(t, bin, sampleInput)
	require.Equal(t, ExitUsageLimit, code, stderr)
}

func TestRunUsageLimitOnStdoutExits4AndLogsReason(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "agent")
	script := "#!/bin/sh\necho 'quota exceeded for claude-opus'\nexit 1\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	code, _, stderr := runWith(t, bin, sampleInput)
	require.Equal(t, ExitUsageLimit, code, stderr)
	require.Contains(t, stderr, "usage limit: quota exceeded for claude-opus")
}

func TestRunUsageLimitCLIErrorResultExits4(t *testing.T) {
	bin, _ := fakeAgent(t, `{"type":"result","subtype":"error","is_error":true,"result":"You've hit your usage limit for this model"}`, 0)
	code, _, stderr := runWith(t, bin, sampleInput)
	require.Equal(t, ExitUsageLimit, code, stderr)
}

func TestRunReapsGrandchildProcessGroup(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "grandchild.pid")
	bin := filepath.Join(dir, "agent")
	script := "#!/bin/sh\nsleep 60 &\necho $! > " + pidFile + "\nexit 1\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	code, _, _ := runWith(t, bin, sampleInput)
	require.Equal(t, ExitAgentFailed, code)
	raw, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, err)
	require.Greater(t, pid, 0)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); err != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d still alive after reviewer exit", pid)
}

func TestRunBadInputExits2(t *testing.T) {
	bin, _ := fakeAgent(t, "", 0)
	code, _, _ := runWith(t, bin, "nope")
	require.Equal(t, ExitBadInput, code)
}

func TestRunFollowUpAllowsEmptyDelta(t *testing.T) {
	bin, record := fakeAgent(t, `{"type":"result","subtype":"success","is_error":false,"result":"`+"```json\\n{\\\"summary\\\":\\\"checked\\\",\\\"findings\\\":[]}\\n```"+`"}`, 0)
	input := `{"repo":"o/r","prNumber":1,"title":"t","diff":"","reviewKind":"delta","previousHeadSha":"aaaaaaa1111111","previousFindings":[{"file":"a.go","line":1,"severity":"error","message":"bug"}],"fullDiff":"+++ b/a.go\n"}`
	code, stdout, stderr := runWith(t, bin, input)
	require.Equal(t, ExitOK, code, stderr)
	require.JSONEq(t, `{"summary":"checked","findings":[]}`, stdout)
	rec, err := os.ReadFile(record)
	require.NoError(t, err)
	require.Contains(t, string(rec), "follow-up review")
	require.Contains(t, string(rec), "delta.diff")
}

func TestPromptFirstReviewUsesFullDiffAndTightSeverities(t *testing.T) {
	in := Input{Repo: "o/r", PRNumber: 7, Title: "Add cache"}
	prompt := Prompt(in, "pr.diff", false)
	require.Contains(t, prompt, "Review the pull request diff in the file pr.diff")
	require.NotContains(t, prompt, "follow-up review")
	require.NotContains(t, prompt, "Do not hunt for brand-new")
	require.Contains(t, prompt, `"error": real bugs, security vulnerabilities, or broken behavior`)
	require.Contains(t, prompt, `"warning": concrete correctness, reliability, or security risks that are likely to matter in practice`)
	require.Contains(t, prompt, "Do not use warning for theoretical edge cases, style, or documentation nits")
	require.Contains(t, prompt, `"info": minor polish or documentation tweaks`)
}

func TestPromptFollowUpReviewIsDeltaAware(t *testing.T) {
	in := Input{
		Repo: "o/r", PRNumber: 7, Title: "Add cache",
		ReviewKind: "delta", PreviousHeadSHA: "aaaaaaa1111111",
		PreviousFindings: []Finding{{File: "cache.go", Line: 12, Severity: "warning", Message: "unbounded map"}},
		FullDiff:         "full-pr",
	}
	prompt := Prompt(in, "delta.diff", true)
	require.Contains(t, prompt, "follow-up review")
	require.Contains(t, prompt, "(repository o/r, PR #7, title \"Add cache\").")
	require.Contains(t, prompt, "previous AgentFlow review covered commit aaaaaaa1111111")
	require.Contains(t, prompt, "delta.diff is the commit delta")
	require.Contains(t, prompt, "pr-full.diff is the current full pull request diff")
	require.Contains(t, prompt, "unbounded map")
	require.Contains(t, prompt, "Verify whether each prior finding was properly resolved")
	require.Contains(t, prompt, "Review the new commit delta thoroughly")
	require.Contains(t, prompt, "Do not hunt for brand-new low-severity or theoretical warning findings on untouched code")
	require.Contains(t, prompt, "genuinely missed error-level correctness or security bug")
	require.Contains(t, prompt, `"warning": concrete correctness, reliability, or security risks`)
}

func TestRunUsesPerReviewModelFromStdin(t *testing.T) {
	bin, record := fakeAgent(t, `{"type":"result","subtype":"success","is_error":false,"result":"`+"```json\\n{\\\"summary\\\":\\\"fine\\\",\\\"findings\\\":[]}\\n```"+`"}`, 0)
	input := `{"repo":"o/r","prNumber":1,"title":"t","model":"claude-opus-5-5-high","diff":"+++ b/a.go\n@@ -0,0 +1 @@\n+x"}`
	code, _, stderr := runWith(t, bin, input)
	require.Equal(t, ExitOK, code, stderr)
	rec, err := os.ReadFile(record)
	require.NoError(t, err)
	require.Contains(t, string(rec), "--model\nclaude-opus-5-5-high")
	require.NotContains(t, string(rec), "grok-4.7")
}
