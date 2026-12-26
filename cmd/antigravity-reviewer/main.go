// antigravity-reviewer is a review.reviewerCommand that runs the headless
// Antigravity CLI (`agy -p --output-format json`) against the PR diff and
// prints a validated {"summary","findings"} verdict. Configuration (env):
//
//	ANTIGRAVITY_AUTH_DIR     optional directory of cached ~/.gemini credentials
//	GEMINI_API_KEY           optional Gemini API key (sets modelProvider=gemini)
//	ANTIGRAVITY_REVIEW_MODEL optional --model (falls back to CURSOR_REVIEW_MODEL)
//	ANTIGRAVITY_REVIEW_TIMEOUT default 12m (falls back to CURSOR_REVIEW_TIMEOUT)
//	ANTIGRAVITY_AGENT_BIN    default "agy"
//	AGENTFLOW_GATEWAY_URL    MCP gateway URL (default in-cluster service; "-" disables)
//	GATEWAY_REVIEWER_KEY     gateway bearer key (written only to isolated HOME/.gemini/config/mcp_config.json)
//	OTEL_EXPORTER_OTLP_ENDPOINT  optional; empty keeps tracing a no-op
//
// Exit codes: 0 ok, 1 agent failure (retryable), 2 bad input/config and
// 3 invalid verdict JSON (both permanent).
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"agent-gateway/internal/reviewer"
	"agent-gateway/internal/telemetry"
)

func main() {
	tel := telemetry.Init(context.Background(), telemetry.Options{ServiceName: "antigravity-reviewer"})
	defer tel.Shutdown(2 * time.Second)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	code := reviewer.RunAntigravity(ctx, reviewer.AntigravityFromEnv(), os.Stdin, os.Stdout, os.Stderr)
	tel.ForceFlush(2 * time.Second)
	os.Exit(code)
}
