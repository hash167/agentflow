// Antigravity reviewer: headless `agy -p` against the PR diff, honouring the
// same stdin/stdout Input/Verdict contract as the Cursor reviewer.
package reviewer

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"agent-gateway/internal/telemetry"
)

const (
	DefaultAgyBin             = "agy"
	DefaultAntigravityTimeout = DefaultTimeout
	AntigravityAuthDirEnv     = "ANTIGRAVITY_AUTH_DIR"
	GeminiAPIKeyEnv           = "GEMINI_API_KEY"
	AntigravityModelEnv       = "ANTIGRAVITY_REVIEW_MODEL"
	AntigravityTimeoutEnv     = "ANTIGRAVITY_REVIEW_TIMEOUT"
	agyMCPConfigRel           = ".gemini/config/mcp_config.json"
	agySettingsRel            = ".gemini/antigravity-cli/settings.json"
	agyAuthArchiveName        = "gemini.tgz"
	agySuccessStatus          = "SUCCESS"
	maxAuthArchiveFileBytes   = 50 << 20
)

// AntigravityConfig is read from the environment by AntigravityFromEnv.
type AntigravityConfig struct {
	AgentBin      string
	Model         string
	Timeout       time.Duration
	GatewayURL    string
	GatewayKeyEnv string
	AuthDir       string
}

// AgyUsage is the token accounting object in the agy JSON envelope.
type AgyUsage struct {
	InputTokens     int `json:"input_tokens"`
	OutputTokens    int `json:"output_tokens"`
	ThinkingTokens  int `json:"thinking_tokens"`
	CacheReadTokens int `json:"cache_read_tokens"`
	TotalTokens     int `json:"total_tokens"`
}

// AgyEnvelope is the --output-format json object printed by `agy -p`.
type AgyEnvelope struct {
	ConversationID  string   `json:"conversation_id"`
	Status          string   `json:"status"`
	Response        string   `json:"response"`
	Error           string   `json:"error"`
	DurationSeconds float64  `json:"duration_seconds"`
	NumTurns        int      `json:"num_turns"`
	Usage           AgyUsage `json:"usage"`
}

func AntigravityFromEnv() AntigravityConfig {
	cfg := AntigravityConfig{
		AgentBin:      envOr("ANTIGRAVITY_AGENT_BIN", DefaultAgyBin),
		Model:         strings.TrimSpace(os.Getenv(AntigravityModelEnv)),
		Timeout:       DefaultAntigravityTimeout,
		GatewayURL:    envOr("AGENTFLOW_GATEWAY_URL", DefaultGatewayURL),
		GatewayKeyEnv: GatewayKeyEnv,
		AuthDir:       strings.TrimSpace(os.Getenv(AntigravityAuthDirEnv)),
	}
	if cfg.Model == "" {
		cfg.Model = strings.TrimSpace(os.Getenv("CURSOR_REVIEW_MODEL"))
	}
	if raw := os.Getenv(AntigravityTimeoutEnv); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			cfg.Timeout = d
		}
	} else if raw := os.Getenv("CURSOR_REVIEW_TIMEOUT"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			cfg.Timeout = d
		}
	}
	if os.Getenv("AGENTFLOW_GATEWAY_URL") == "-" {
		cfg.GatewayURL = ""
	}
	return cfg
}

// AntigravityMCPConfig returns isolated HOME/.gemini/config/mcp_config.json.
// agy does not expand ${env:...} placeholders, so the gateway key is resolved
// from the process environment into this isolated 0600 file outside the
// workspace (and deleted with the temp workdir).
func AntigravityMCPConfig(url, key, traceparent string) []byte {
	headers := map[string]string{}
	if key != "" {
		headers["Authorization"] = "Bearer " + key
	}
	if traceparent != "" {
		headers["traceparent"] = traceparent
	}
	cfg := map[string]any{
		"mcpServers": map[string]any{
			MCPServerName: map[string]any{
				"serverUrl": url,
				"headers":   headers,
			},
		},
	}
	out, _ := json.MarshalIndent(cfg, "", "  ")
	return out
}

// AntigravitySettings returns session settings: sandbox on, writes/commands
// denied, non-workspace access disabled, reads and the review gateway MCP
// tools allowed. When geminiAPIKey is true, modelProvider is set so
// GEMINI_API_KEY is actually used.
func AntigravitySettings(geminiAPIKey, withGateway bool) []byte {
	allow := []string{"read_file(*)"}
	if withGateway {
		allow = append(allow, "mcp("+MCPServerName+"/*)")
	}
	cfg := map[string]any{
		"agentMode":               "",
		"toolPermission":          "request-review",
		"enableTerminalSandbox":   true,
		"allowNonWorkspaceAccess": false,
		"permissions": map[string]any{
			"allow": allow,
			"deny":  []string{"write_file(*)", "command(*)", "execute_url(*)", "read_url(*)"},
		},
	}
	if geminiAPIKey {
		cfg["modelProvider"] = "gemini"
	}
	out, _ := json.MarshalIndent(cfg, "", "  ")
	return out
}

// AntigravityArgs returns the agy argv (without the binary).
func AntigravityArgs(cfg AntigravityConfig, prompt, settingsPath string) []string {
	args := []string{
		"--output-format", "json",
		"--print-timeout", formatPrintTimeout(cfg.Timeout),
		"--sandbox",
		"--disable-slash-commands",
		"--no-server",
	}
	if cfg.Model != "" {
		args = append(args, "--model", cfg.Model)
	}
	if settingsPath != "" {
		args = append(args, "--settings", settingsPath)
	}
	return append(args, "-p", prompt)
}

func formatPrintTimeout(d time.Duration) string {
	if d <= 0 {
		d = DefaultAntigravityTimeout
	}
	if d%time.Minute == 0 {
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}
	secs := int(d / time.Second)
	if secs < 1 {
		secs = 1
	}
	return fmt.Sprintf("%ds", secs)
}

// ParseAgyEnvelope unwraps the JSON object agy printed on stdout.
// It tries the full output first (supporting pretty-printed multi-line JSON),
// falling back to the final non-empty line if stray log lines precede JSON.
func ParseAgyEnvelope(stdout []byte) (AgyEnvelope, error) {
	trimmed := bytes.TrimSpace(stdout)
	if len(trimmed) == 0 {
		return AgyEnvelope{}, fmt.Errorf("%w: agy printed no JSON envelope", ErrInvalidOutput)
	}
	var env AgyEnvelope
	err := json.Unmarshal(trimmed, &env)
	if err != nil {
		if i := bytes.LastIndexByte(trimmed, '\n'); i >= 0 {
			last := bytes.TrimSpace(trimmed[i+1:])
			var lastEnv AgyEnvelope
			if lastErr := json.Unmarshal(last, &lastEnv); lastErr == nil {
				env = lastEnv
				err = nil
			}
		}
	}
	if err != nil {
		return AgyEnvelope{}, fmt.Errorf("%w: agy did not print a JSON result envelope: %v", ErrInvalidOutput, err)
	}
	if env.Status == "" && env.Response == "" && env.Error == "" {
		return AgyEnvelope{}, fmt.Errorf("%w: agy JSON envelope is missing status", ErrInvalidOutput)
	}
	return env, nil
}

// ParseAgyOutput returns the assistant text from a successful envelope.
func ParseAgyOutput(stdout []byte) (string, AgyEnvelope, error) {
	env, err := ParseAgyEnvelope(stdout)
	if err != nil {
		return "", AgyEnvelope{}, err
	}
	if env.Status != agySuccessStatus {
		msg := strings.TrimSpace(env.Error)
		if msg == "" {
			msg = strings.TrimSpace(env.Response)
		}
		if msg == "" {
			msg = "no error message"
		}
		return "", env, fmt.Errorf("agy status %s: %s", env.Status, telemetry.Redact(msg))
	}
	return env.Response, env, nil
}

// PrepareAntigravityHome copies optional cached credentials into an isolated
// HOME/.gemini and writes read-only settings. Concurrent reviews never share
// this directory, and a read-only ANTIGRAVITY_AUTH_DIR mount is never written.
func PrepareAntigravityHome(home, authDir string, geminiAPIKey, withGateway bool) (settingsPath string, err error) {
	geminiHome := filepath.Join(home, ".gemini")
	if err := os.MkdirAll(geminiHome, 0o700); err != nil {
		return "", err
	}
	authDir = strings.TrimSpace(authDir)
	if authDir != "" {
		if err := installAuthDir(authDir, geminiHome); err != nil {
			return "", err
		}
	}
	// Never inherit personal MCP servers from the auth cache into an untrusted review.
	_ = os.Remove(filepath.Join(home, agyMCPConfigRel))
	settingsPath = filepath.Join(home, agySettingsRel)
	if err := os.MkdirAll(filepath.Dir(settingsPath), 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(settingsPath, AntigravitySettings(geminiAPIKey, withGateway), 0o600); err != nil {
		return "", err
	}
	return settingsPath, nil
}

func installAuthDir(src, dest string) error {
	info, err := os.Stat(src)
	if err != nil {
		return fmt.Errorf("%s %s: %w", AntigravityAuthDirEnv, src, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s %s is not a directory", AntigravityAuthDirEnv, src)
	}
	srcReal, err := filepath.EvalSymlinks(src)
	if err != nil {
		return fmt.Errorf("%s %s: %w", AntigravityAuthDirEnv, src, err)
	}
	archive := filepath.Join(src, agyAuthArchiveName)
	if _, err := os.Lstat(archive); err == nil {
		resolvedArchive, err := filepath.EvalSymlinks(archive)
		if err != nil {
			return fmt.Errorf("resolving %s: %w", archive, err)
		}
		if !isWithin(srcReal, resolvedArchive) {
			return fmt.Errorf("refusing to follow symlink %s outside %s", archive, src)
		}
		if st, err := os.Stat(resolvedArchive); err == nil && st.Mode().IsRegular() {
			return extractGeminiArchive(resolvedArchive, dest)
		}
	}
	return copyAuthTree(src, srcReal, dest)
}

func copyAuthTree(src, srcReal, dest string) error {
	src = filepath.Clean(src)
	srcReal = filepath.Clean(srcReal)
	dest = filepath.Clean(dest)
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dest, 0o700)
		}
		if skipAuthRel(rel) {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dest, rel)
		if !isWithin(dest, target) {
			return fmt.Errorf("refusing to copy %s outside %s", path, dest)
		}
		readPath := path
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, evalErr := filepath.EvalSymlinks(path)
			if evalErr != nil {
				return evalErr
			}
			if !isWithin(srcReal, resolved) {
				return fmt.Errorf("refusing to follow symlink %s outside %s", path, src)
			}
			followed, statErr := os.Stat(resolved)
			if statErr != nil {
				return statErr
			}
			info = followed
			readPath = resolved
		}
		if info.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		data, err := os.ReadFile(readPath)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
}

func skipAuthRel(rel string) bool {
	base := filepath.Base(rel)
	return base == agyAuthArchiveName || strings.HasPrefix(base, "..")
}

func isWithin(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}

func extractGeminiArchive(archive, dest string) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("reading %s: %w", archive, err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.Clean(hdr.Name)
		if name == ".gemini" {
			continue
		}
		name = strings.TrimPrefix(name, ".gemini/")
		name = strings.TrimPrefix(name, string(os.PathSeparator))
		if name == "" || name == "." {
			continue
		}
		if strings.HasPrefix(name, "..") {
			return fmt.Errorf("archive entry %q escapes the auth directory", hdr.Name)
		}
		target := filepath.Join(dest, name)
		if !isWithin(dest, target) {
			return fmt.Errorf("archive entry %q escapes the auth directory", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o700); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				return err
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return err
			}
			n, copyErr := io.Copy(out, io.LimitReader(tr, maxAuthArchiveFileBytes+1))
			closeErr := out.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			if n > maxAuthArchiveFileBytes {
				return fmt.Errorf("archive entry %q exceeds maximum file size", hdr.Name)
			}
		}
	}
}

func authDirHasFiles(authDir string) bool {
	entries, err := os.ReadDir(authDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "..") {
			return true
		}
	}
	return false
}

func antigravityAuthReady(authDir string, geminiAPIKey bool) error {
	if geminiAPIKey {
		return nil
	}
	if strings.TrimSpace(authDir) == "" {
		return fmt.Errorf("authentication required: set %s to a copy of ~/.gemini or set %s", AntigravityAuthDirEnv, GeminiAPIKeyEnv)
	}
	if !authDirHasFiles(authDir) {
		return fmt.Errorf("authentication required: %s %s is missing or empty (and %s is unset)", AntigravityAuthDirEnv, authDir, GeminiAPIKeyEnv)
	}
	return nil
}

// RunAntigravity executes one Antigravity review. It returns the process exit code.
func RunAntigravity(ctx context.Context, cfg AntigravityConfig, stdin io.Reader, stdout, stderr io.Writer) int {
	logf := func(format string, args ...any) { fmt.Fprintf(stderr, "antigravity-reviewer: "+format+"\n", args...) }
	ctx = telemetry.ExtractEnv(ctx, os.Environ())
	ctx, cliSpan := telemetry.Start(ctx, telemetry.SpanCLIRun,
		attribute.String(telemetry.AttrGenAIOp, "invoke_agent"),
		attribute.String(telemetry.AttrGenAIProvider, telemetry.ProviderAntigravity),
		attribute.String(telemetry.AttrGenAIModel, cfg.Model),
		attribute.String(telemetry.AttrCLIOutputFormat, "json"),
		attribute.String(telemetry.AttrPromptVersion, PromptTemplateVersion),
		attribute.String(telemetry.AttrPromptHash, PromptTemplateHash()),
		attribute.Int(telemetry.AttrReviewerTimeoutS, int(cfg.Timeout.Seconds())),
		attribute.Bool(telemetry.AttrReviewerGateway, cfg.GatewayURL != ""),
	)
	var diagTail string
	finish := func(code int, err error) int {
		if err != nil {
			class := telemetry.Classify(err, diagTail)
			telemetry.SetOutcome(cliSpan, telemetry.OutcomeFor(err, diagTail, "", 0, false), class, "")
			telemetry.End(cliSpan, err, diagTail)
		} else {
			cliSpan.End()
		}
		telemetry.Current().ForceFlush(2 * time.Second)
		return code
	}

	raw, err := io.ReadAll(stdin)
	if err != nil {
		logf("cannot read stdin: %v", err)
		return finish(ExitBadInput, err)
	}
	var in Input
	if err := json.Unmarshal(raw, &in); err != nil {
		logf("invalid input JSON: %v", err)
		return finish(ExitBadInput, err)
	}
	if m := strings.TrimSpace(in.Model); m != "" {
		cfg.Model = m
		cliSpan.SetAttributes(attribute.String(telemetry.AttrGenAIModel, cfg.Model))
	}
	cliSpan.SetAttributes(
		attribute.String(telemetry.AttrRepo, in.Repo),
		attribute.Int(telemetry.AttrPRNumber, in.PRNumber),
		attribute.Int(telemetry.AttrDiffBytes, len(in.Diff)),
	)
	if strings.TrimSpace(in.Diff) == "" && !in.followUp() {
		logf("input has an empty diff")
		return finish(ExitBadInput, fmt.Errorf("empty diff"))
	}
	geminiKey := strings.TrimSpace(os.Getenv(GeminiAPIKeyEnv)) != ""
	if err := antigravityAuthReady(cfg.AuthDir, geminiKey); err != nil {
		logf("%v", err)
		return finish(ExitBadInput, err)
	}
	gateway := cfg.GatewayURL != "" && os.Getenv(cfg.GatewayKeyEnv) != ""
	if cfg.GatewayURL != "" && !gateway {
		logf("%s not set; running without the MCP gateway", cfg.GatewayKeyEnv)
	}
	cliSpan.SetAttributes(attribute.Bool(telemetry.AttrReviewerGateway, gateway))

	_, prep := telemetry.Start(ctx, telemetry.SpanReviewerPrepare)
	workdir, err := os.MkdirTemp("", "antigravity-review-*")
	if err != nil {
		logf("cannot create workdir: %v", err)
		telemetry.End(prep, err, "")
		return finish(ExitAgentFailed, err)
	}
	defer os.RemoveAll(workdir)
	home := filepath.Join(workdir, ".home")
	ws := filepath.Join(workdir, "ws")
	for _, dir := range []string{home, ws} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			logf("cannot create %s: %v", dir, err)
			telemetry.End(prep, err, "")
			return finish(ExitAgentFailed, err)
		}
	}
	authDir := cfg.AuthDir
	if authDir != "" && !authDirHasFiles(authDir) {
		if geminiKey {
			logf("%s %s is unavailable or empty; continuing with %s", AntigravityAuthDirEnv, authDir, GeminiAPIKeyEnv)
			authDir = ""
		} else {
			err := fmt.Errorf("%s %s is missing or empty", AntigravityAuthDirEnv, authDir)
			logf("%v", err)
			telemetry.End(prep, err, "")
			return finish(ExitBadInput, err)
		}
	}
	settingsPath, err := PrepareAntigravityHome(home, authDir, geminiKey, gateway)
	if err != nil {
		logf("cannot prepare isolated HOME: %v", err)
		telemetry.End(prep, err, "")
		return finish(ExitAgentFailed, err)
	}
	diffName := "pr.diff"
	if in.followUp() {
		diffName = "delta.diff"
	}
	if err := os.WriteFile(filepath.Join(ws, diffName), []byte(in.Diff), 0o600); err != nil {
		logf("cannot write diff: %v", err)
		telemetry.End(prep, err, "")
		return finish(ExitAgentFailed, err)
	}
	if in.followUp() && strings.TrimSpace(in.FullDiff) != "" {
		if err := os.WriteFile(filepath.Join(ws, "pr-full.diff"), []byte(in.FullDiff), 0o600); err != nil {
			logf("cannot write full diff: %v", err)
			telemetry.End(prep, err, "")
			return finish(ExitAgentFailed, err)
		}
	}
	if in.followUp() {
		rawFindings, err := json.MarshalIndent(in.PreviousFindings, "", "  ")
		if err != nil {
			rawFindings = []byte("[]")
		}
		if err := os.WriteFile(filepath.Join(ws, "previous-findings.json"), rawFindings, 0o600); err != nil {
			logf("cannot write previous findings: %v", err)
			telemetry.End(prep, err, "")
			return finish(ExitAgentFailed, err)
		}
	}
	if gateway {
		mcpPath := filepath.Join(home, agyMCPConfigRel)
		if err := os.MkdirAll(filepath.Dir(mcpPath), 0o700); err != nil {
			logf("cannot create mcp config dir: %v", err)
			telemetry.End(prep, err, "")
			return finish(ExitAgentFailed, err)
		}
		key := os.Getenv(cfg.GatewayKeyEnv)
		traceparent := os.Getenv("TRACEPARENT")
		if err := os.WriteFile(mcpPath, AntigravityMCPConfig(cfg.GatewayURL, key, traceparent), 0o600); err != nil {
			logf("cannot write mcp_config.json: %v", err)
			telemetry.End(prep, err, "")
			return finish(ExitAgentFailed, err)
		}
	}
	telemetry.End(prep, nil, "")

	runCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	_, sub := telemetry.Start(ctx, telemetry.SpanReviewerSubproc)
	cmd := exec.CommandContext(runCtx, cfg.AgentBin, AntigravityArgs(cfg, Prompt(in, diffName, gateway), settingsPath)...)
	cmd.Dir = ws
	extra := []string{
		"HOME=" + home,
		"XDG_CACHE_HOME=" + filepath.Join(home, ".cache"),
		"XDG_CONFIG_HOME=" + filepath.Join(home, ".config"),
	}
	if geminiKey {
		extra = append(extra, GeminiAPIKeyEnv+"="+os.Getenv(GeminiAPIKeyEnv))
	}
	cmd.Env = telemetry.ChildEnv(isolatedAntigravityCLIEnv(extra...), ctx, "antigravity-reviewer")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	var out bytes.Buffer
	var errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = io.MultiWriter(stderr, &tailBuffer{buf: &errBuf, max: maxStderrTailBytes})

	started := time.Now()
	modelLog := cfg.Model
	if modelLog == "" {
		modelLog = "(agy default)"
	}
	logf("running %s --model %s (gateway=%v, timeout=%s, api_key=%v)", filepath.Base(cfg.AgentBin), modelLog, gateway, cfg.Timeout, geminiKey)
	runErr := cmd.Run()
	elapsed := time.Since(started).Round(time.Millisecond)
	if cmd.Process != nil {
		sub.SetAttributes(attribute.Int(telemetry.AttrProcessPID, cmd.Process.Pid))
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	stderrTail := errBuf.String()
	diagTail = stderrTail
	if runCtx.Err() == context.DeadlineExceeded {
		logf("agy timed out after %s", cfg.Timeout)
		sub.SetAttributes(attribute.String(telemetry.AttrReviewerExitClass, "killed"))
		telemetry.End(sub, runCtx.Err(), stderrTail)
		return finish(ExitAgentFailed, runCtx.Err())
	}

	env, parseErr := ParseAgyEnvelope(out.Bytes())
	if parseErr == nil {
		logAgyMetadata(logf, env)
		cliSpan.SetAttributes(
			attribute.Int64(telemetry.AttrCLIDurationMS, int64(env.DurationSeconds*1000)),
			attribute.Bool(telemetry.AttrCLIIsError, env.Status != agySuccessStatus),
		)
		if env.ConversationID != "" {
			cliSpan.SetAttributes(attribute.String(telemetry.AttrCLISession, env.ConversationID))
		}
	}

	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			sub.SetAttributes(attribute.Int(telemetry.AttrProcessExit, exitErr.ExitCode()))
		}
		outTail := tailString(out.String(), maxStderrTailBytes)
		combined := stderrTail
		if outTail != "" {
			combined = stderrTail + "\n" + outTail
		}
		if parseErr != nil {
			logf("agy failed after %s: %v", elapsed, runErr)
			class := telemetry.Classify(runErr, combined)
			exitClass := "agent_failed"
			code := ExitAgentFailed
			if class == telemetry.ClassUsageLimit {
				exitClass = "usage_limit"
				code = ExitUsageLimit
				diagTail = combined
				if telemetry.Classify(runErr, stderrTail) != telemetry.ClassUsageLimit && outTail != "" {
					logf("usage limit: %s", telemetry.Truncate(telemetry.Redact(strings.TrimSpace(outTail)), 300))
				}
			}
			sub.SetAttributes(attribute.String(telemetry.AttrReviewerExitClass, exitClass), attribute.String(telemetry.AttrErrorClass, class))
			telemetry.End(sub, runErr, diagTail)
			return finish(code, runErr)
		}
		// agy exited non-zero but still printed a JSON envelope (typically status: ERROR).
		subErr := runErr
		if env.Status != agySuccessStatus {
			msg := strings.TrimSpace(env.Error)
			if msg == "" {
				msg = strings.TrimSpace(env.Response)
			}
			subErr = fmt.Errorf("agy status %s: %s", env.Status, telemetry.Truncate(telemetry.Redact(msg), 300))
		}
		class := telemetry.Classify(subErr, combined)
		exitClass := "agent_failed"
		code := ExitAgentFailed
		if class == telemetry.ClassUsageLimit {
			exitClass = "usage_limit"
			code = ExitUsageLimit
			diagTail = combined
		}
		sub.SetAttributes(attribute.String(telemetry.AttrReviewerExitClass, exitClass), attribute.String(telemetry.AttrErrorClass, class))
		telemetry.End(sub, subErr, diagTail)
		logf("%v", subErr)
		return finish(code, subErr)
	}
	if parseErr != nil {
		logf("%v", telemetry.Redact(parseErr.Error()))
		sub.SetAttributes(attribute.String(telemetry.AttrReviewerExitClass, "invalid_output"), attribute.Int(telemetry.AttrProcessExit, 0))
		telemetry.End(sub, parseErr, "")
		return finish(ExitInvalidOutput, parseErr)
	}
	sub.SetAttributes(attribute.String(telemetry.AttrReviewerExitClass, "ok"), attribute.Int(telemetry.AttrProcessExit, 0))
	telemetry.End(sub, nil, "")

	_, parse := telemetry.Start(ctx, telemetry.SpanReviewerParse, attribute.String(telemetry.AttrParseStage, "envelope"))
	if env.Status != agySuccessStatus {
		msg := strings.TrimSpace(env.Error)
		if msg == "" {
			msg = strings.TrimSpace(env.Response)
		}
		err := fmt.Errorf("agy status %s: %s", env.Status, telemetry.Truncate(telemetry.Redact(msg), 300))
		class := telemetry.Classify(err, stderrTail)
		parse.SetAttributes(attribute.String(telemetry.AttrErrorClass, class))
		telemetry.End(parse, err, "")
		logf("%v", err)
		if class == telemetry.ClassUsageLimit {
			return finish(ExitUsageLimit, err)
		}
		return finish(ExitAgentFailed, err)
	}
	verdict, err := ExtractVerdict(env.Response)
	if err != nil {
		logf("%v", telemetry.Redact(err.Error()))
		parse.SetAttributes(attribute.String(telemetry.AttrParseStage, "verdict"))
		telemetry.End(parse, err, "")
		return finish(ExitInvalidOutput, err)
	}
	parse.SetAttributes(
		attribute.String(telemetry.AttrParseStage, "validate"),
		attribute.Int(telemetry.AttrFindingsCount, len(verdict.Findings)),
	)
	telemetry.End(parse, nil, "")
	logf("verdict ok in %s: %d finding(s)", elapsed, len(verdict.Findings))
	if err := json.NewEncoder(stdout).Encode(verdict); err != nil {
		logf("cannot write verdict: %v", err)
		return finish(ExitAgentFailed, err)
	}
	outcome := telemetry.OutcomeReviewed
	if len(verdict.Findings) == 0 {
		outcome = telemetry.OutcomeReviewedClean
	}
	telemetry.SetOutcome(cliSpan, outcome, "", "")
	cliSpan.End()
	telemetry.Current().ForceFlush(2 * time.Second)
	return ExitOK
}

func logAgyMetadata(logf func(string, ...any), env AgyEnvelope) {
	logf("agy status=%s duration=%.2fs conversation_id=%s turns=%d usage input=%d output=%d thinking=%d cache_read=%d total=%d",
		env.Status, env.DurationSeconds, env.ConversationID, env.NumTurns,
		env.Usage.InputTokens, env.Usage.OutputTokens, env.Usage.ThinkingTokens, env.Usage.CacheReadTokens, env.Usage.TotalTokens)
}
