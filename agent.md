# agent.md

Guidance for coding agents working in **AgentFlow** (`module agent-gateway`).

## What This Repo Is

AgentFlow is a self-hosted remote agent platform for automated pull-request code review, written in Go (`go 1.26.0`). It has two main planes plus a pluggable reviewer subprocess and optional OpenTelemetry tracing:

1. **Gateway (`cmd/gateway`) — tool/data plane**: A stateless Streamable HTTP MCP endpoint (`POST /mcp`) that aggregates upstream MCP servers (`stdio` or `http`), authenticates callers with per-agent bearer API keys, enforces per-key tool allowlists (`"*"`, `"<upstream>:*"`, `"<upstream>:<tool>"`), namespaces tools as `<upstream>__<tool>`, and writes JSONL audit logs.
2. **Orchestrator (`cmd/orchestrator`) — control plane**: A Temporal worker hosting `CodeReviewWorkflow` and `PRPollerWorkflow`, plus an internal HTTP server (`GET /healthz`, `GET /reviews`) and operator CLI subcommands (`trigger-poller`, `trigger-poller retry-skipped`).
3. **Reviewer subprocess (`cmd/cursor-reviewer`, `cmd/mock-reviewer`)**: Reads JSON on stdin (`{"repo","prNumber","title","diff",...}`) and writes JSON verdict on stdout (`{"summary","findings":[{file,line,severity,message}]}`). `cursor-reviewer` wraps the headless Cursor CLI in an isolated workspace/env with read-only permissions and optional MCP gateway access.
4. **Telemetry (`internal/telemetry`)**: Optional OTLP tracing (no-op by default when no endpoint is set) emitting short completed spans for polls, review cycles, attempts, CLI runs, and gateway tool calls with secret redaction.

## Repository Layout

```text
cmd/
  gateway/            MCP gateway entrypoint (:4817)
  demo-upstream/      Bundled stdio MCP server (echo, current_time, sha256, generate_uuid)
  smoke/              End-to-end smoke test against a running gateway
  orchestrator/       Temporal worker + PR poller + HTTP status server (:4819) + operator CLI
  cursor-reviewer/    Headless Cursor CLI reviewer wrapper
  mock-reviewer/      Deterministic regex-based stand-in reviewer (no credentials)
internal/
  config/             Gateway config loading, ${VAR} substitution, validation
  policy/             Per-key allow-pattern matching and <upstream>__<tool> namespacing
  audit/              Thread-safe JSONL audit logger
  upstream/           Upstream MCP client manager (stdio + Streamable HTTP, 15s tool cache)
  gateway/            HTTP handler, bearer auth, per-principal MCP server, policy middleware
  reviewer/           Cursor CLI prompt, env isolation, workspace setup, envelope/verdict parsing
  telemetry/          OTel init, spans, correlation attrs, error classifier, redaction, interceptors
  orchestrator/
    config.go         Orchestrator config schema, defaults, timeout/worker/budget validation
    types.go          ReviewRequest, ReviewResult, Status, CleanForApproval, signal/query names
    labels.go         Label rules, model overrides, workflow IDs, comment/approval markers
    workflow.go       CodeReviewWorkflow (fetch -> followup -> review -> post loop + new-push signal)
    activities.go     FetchDiff, RunReviewAgent, PostReview, file/GitHub sinks, approval sync
    followup.go       PrepareFollowUp delta-aware re-reviews & fallback to full diff
    github.go         Minimal GitHub REST client (ETag cache, pagination, comments, compare, reviews)
    github_auth.go    GitHub App RS256 JWT + cached installation token exchange, PAT fallback
    poller.go         PRPollerWorkflow, Schedule setup, ListOpenPRs, LastReviewedTargets, StartReviewTargets
    operator.go       CLI arg parsing, trigger-poller, retry-skipped planning & execution
    trace.go          Correlation helpers, config hash, diff SHA-256 / file count helpers
deploy/
  k8s/                Kubernetes manifests & configs (gateway, orchestrator, otel-collector)
  systemd/            Single-host systemd units (temporal-dev, agent-gateway, orchestrator)
docs/
  architecture.md     Two-page architecture writeup with Mermaid diagrams and file map
  tracing.md          OTel tracing activation, Honeycomb queries, rollback
  tracing-span-design.md  Span design proposal
  eval-runner-plan.md     Eval runner plan proposal
```

## Build & Test Commands

```bash
go test ./...                          # Run full unit & Temporal test-suite tests
go test -race ./...                    # Check for data races
go vet ./...                           # Static checks
go build ./cmd/gateway                 # Build gateway binary
go build ./cmd/orchestrator            # Build orchestrator binary
go build ./cmd/cursor-reviewer         # Build cursor-reviewer binary
go build ./cmd/mock-reviewer           # Build mock-reviewer binary
go build ./cmd/demo-upstream           # Build demo-upstream binary
go run ./cmd/smoke                     # End-to-end smoke test against running gateway (:4817)
```

All 5 production binaries (`gateway`, `demo-upstream`, `orchestrator`, `mock-reviewer`, `cursor-reviewer`) are compiled statically in `Dockerfile` (base: `debian:bookworm-slim` runtime because the bundled Cursor CLI uses dynamically linked Node.js).

## Key Conventions & Invariants

### Security & Isolation
- **Reviewer env isolation**: `RunReviewAgent` executes the reviewer with `reviewer.IsolatedEnv(...)`. Never pass orchestrator secrets (`GITHUB_TOKEN`, `GITHUB_APP_PRIVATE_KEY`, `WEBHOOK_TOKEN`, etc.) into the reviewer subprocess.
- **No secrets on disk**: `.cursor/mcp.json` references `${env:GATEWAY_REVIEWER_KEY}` and `${env:TRACEPARENT}` by name, never by literal value.
- **Trusted comment/approval authorship**: Both `FindReviewComment` and `isAgentFlowApproval` require the author login to match the authenticated AgentFlow account (`GET /user` for PAT, `{app-slug}[bot]` from `GET /app` for GitHub App). Never trust markers from arbitrary users.
- **Canonical GitHub diff URL**: `FetchDiff` rewrites GitHub API / github-sink `diffUrl`s to `<apiBase>/repos/<repo>/pulls/<pr>` so a caller-supplied URL cannot redirect the bearer token.
- **Telemetry privacy**: Never attach raw diffs, prompts, finding messages, tool args/results, or credentials to spans. Use `telemetry.SafeMessage` / `telemetry.SafeStderr` / `telemetry.Sanitize`.
- **Constant-time bearer auth**: Gateway API key lookup uses `crypto/subtle.ConstantTimeCompare`.

### Temporal & Determinism
- **Workflow determinism**: Code inside `CodeReviewWorkflow` and `PRPollerWorkflow` must stay deterministic (no env reads, no direct I/O, no random UUIDs). Tracing uses the replay-safe Temporal interceptor; manual spans live in activities/subprocesses.
- **Fresh structs per loop cycle**: In `CodeReviewWorkflow`, decode `PrepareFollowUp` into a fresh `ReviewRequest` and declare `var result ReviewResult` inside the `for` loop — otherwise `encoding/json.Unmarshal` preserves stale `omitempty` fields from previous cycles.
- **Non-retryable errors**: Permanent failures use `temporal.NewNonRetryableApplicationError`:
  - `DiffFetchPermanent` (bad URL, 401/404 on diff fetch)
  - `ReviewerPermanentError` (exit code 2 bad input, exit code 3 invalid output)
  - `ReviewerInvalidJSON` (orchestrator failed to parse reviewer stdout JSON)
  - `GitHubPermanentError` (non-rate-limited 401/403/404/422)
  - `GitHubAuthConfigError` / `GitHubAppAuthError` / `MissingGitHubToken`
  - **Rate-limited HTTP 403/429 must stay retryable** (use `isGitHubRateLimited(resp)`).
- **Workflow IDs & Markers**:
  - Workflow ID: `review:<repo>#<pr>:<labelKey>`
  - Comment marker: `<!-- agentflow-review -->` (`default`) or `<!-- agentflow-review:<key> -->`
  - Approval marker: `<!-- agentflow-approval -->` (`default`) or `<!-- agentflow-approval:<key> -->`
  - Head/model/findings/skipped markers: `<!-- agentflow-head: <sha> -->`, `<!-- agentflow-model: <model> -->`, `<!-- agentflow-findings: [...] -->`, `<!-- agentflow-skipped -->`

### Diff Budget & Timeouts
- `review.maxDiffBytes` defaults to `500000` (must be `> 0`; no env var overrides it).
- `FetchDiff` reads at most `maxDiffBytes + 1` bytes. A diff of length `maxDiffBytes + 1` is treated as hitting the fetch cap and is **skipped** (never reviewed as truncated).
- `review.reviewerTimeout` defaults to `12m`; `review.activityTimeout` defaults to `15m` and must be at least `1m` greater than `reviewerTimeout`.
- Heartbeats fire every `10s` with a `1m` `HeartbeatTimeout`.

### Reviewer Exit Codes
- `0`: valid JSON verdict printed to stdout
- `1`: retryable agent failure (crash, timeout, `is_error: true`)
- `2`: permanent bad input / missing config (`CURSOR_API_KEY` unset, invalid stdin JSON, empty non-delta diff)
- `3`: permanent invalid output (CLI envelope missing/unexpected or verdict validation failed)

### Configuration Files & Env Vars
- **Gateway**: CLI arg -> `GATEWAY_CONFIG` -> `./gateway.config.json`. `${VAR}` substitution fails loudly if unset.
- **Orchestrator**: CLI arg -> `ORCHESTRATOR_CONFIG` -> `./orchestrator.config.json`.
- **GitHub auth**: All-or-nothing App vars (`GITHUB_APP_ID`, `GITHUB_APP_INSTALLATION_ID`, `GITHUB_APP_PRIVATE_KEY` or `GITHUB_APP_PRIVATE_KEY_PATH`); falls back to `GITHUB_TOKEN` only when *no* App var is set.
- **Reviewer**: `CURSOR_API_KEY`, `CURSOR_REVIEW_MODEL` (default `grok-4.7`), `CURSOR_REVIEW_TIMEOUT` (overridden by orchestrator from `review.reviewerTimeout`), `CURSOR_AGENT_BIN`, `AGENTFLOW_GATEWAY_URL` (`-` disables), `GATEWAY_REVIEWER_KEY`, `CURSOR_REVIEW_MODE`.
- **Tracing**: `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf` or `grpc`), `OTEL_SERVICE_NAME`, `AGENTFLOW_ENVIRONMENT`, `AGENTFLOW_RUN_KIND`, `AGENTFLOW_TRACING=0` to force off.

## Making Changes Safely
1. Keep Temporal workflows backward-compatible with in-flight executions; do not change signal/query names (`new-push`, `status`) or workflow ID formats.
2. When modifying `deploy/k8s/otel-collector-config.yaml`, keep broad `.*prompt.*` blocking with `ignored_keys` explicitly allowlisting `agentflow.prompt.template_hash` and `agentflow.prompt.template_version`, aligned with `internal/telemetry/redaction.go`.
3. Always run `go test ./...` and add targeted tests using `go.temporal.io/sdk/testsuite` for orchestrator changes and `httptest.NewServer` for HTTP/GitHub changes.
4. For manual operations on Kubernetes, use `orchestrator trigger-poller` or `orchestrator trigger-poller retry-skipped owner/repo PR FULL_SHA` (overlap policy is `Skip`).
