# AgentFlow Architecture

AgentFlow is a self-hosted remote code-review platform written in Go (`module agent-gateway`). It separates concerns into two independent runtime planes—a **control plane** (`orchestrator`) built on Temporal and a **tool/data plane** (`agent-gateway`) speaking stateless MCP over Streamable HTTP—plus an isolated **reviewer subprocess** and an optional **OpenTelemetry tracing** pipeline.

---

## 1. High-Level System Architecture

```mermaid
flowchart TB
    subgraph External["External Systems"]
        GH["GitHub REST API<br/>(repos, pulls, diffs, compare, comments, reviews)"]
        TEMP["Temporal Cluster<br/>(Schedules, Workflows, Task Queue)"]
        CUR["Cursor Cloud / API<br/>(model inference)"]
        HC["Honeycomb / OTLP Backend"]
    end

    subgraph K8s["Cluster / Host Runtime"]
        subgraph CP["Control Plane (cmd/orchestrator :4819)"]
            HTTP["HTTP Status Server<br/>GET /healthz, GET /reviews"]
            OP["Operator CLI<br/>trigger-poller / retry-skipped"]
            WK["Temporal Worker<br/>(maxConcurrentActivities=4)"]
            WF1["PRPollerWorkflow<br/>(Schedule: 15m, overlap Skip)"]
            WF2["CodeReviewWorkflow<br/>(1 per PR × label key)"]
            ACT["Activities<br/>ListOpenPRs / LastReviewedTargets / StartReviewTargets<br/>FetchDiff / PrepareFollowUp / RunReviewAgent / PostReview"]
        end

        subgraph REV["Isolated Reviewer Subprocess"]
            CR["cmd/cursor-reviewer<br/>(or cmd/mock-reviewer)"]
            CLI["Cursor CLI (agent --print)<br/>read-only .cursor/cli.json<br/>ephemeral HOME + ws"]
        end

        subgraph DP["Tool / Data Plane (cmd/gateway :4817)"]
            AUTH["Bearer Auth<br/>(constant-time key lookup)"]
            POL["Policy Middleware<br/>(* | up:* | up:tool)"]
            MGR["Upstream Manager<br/>(15s tool cache)"]
            AUD["Audit Logger<br/>(JSONL)"]
        end

        DEMO["cmd/demo-upstream<br/>(stdio MCP)"]
        OTH["Other Upstream MCP Servers<br/>(stdio or Streamable HTTP)"]
        OTEL["OTel Collector<br/>(:4317 gRPC / :4318 HTTP)"]
    end

    TEMP <--> WK
    WK --> WF1
    WK --> WF2
    WF1 --> ACT
    WF2 --> ACT
    OP --> TEMP
    OP --> GH
    HTTP --> TEMP

    ACT <-->|"App JWT / install token or PAT<br/>ETag conditional GETs"| GH
    ACT -->|"stdin JSON / stdout verdict<br/>IsolatedEnv (no GitHub secrets)"| CR
    CR --> CLI
    CLI -->|"HTTPS"| CUR
    CLI -->|"POST /mcp (Bearer ${env:GATEWAY_REVIEWER_KEY})<br/>traceparent header"| AUTH

    AUTH --> POL
    POL --> MGR
    POL --> AUD
    MGR <--> DEMO
    MGR <--> OTH

    CP -.->|"OTLP (no-op if unset)"| OTEL
    CR -.->|"OTLP (TRACEPARENT linked)"| OTEL
    DP -.->|"OTLP (GET /healthz skipped)"| OTEL
    OTEL -.->|"redaction + batch"| HC
```

### Core Architectural Properties

- **Outbound-only discovery (no public webhook)**: A Temporal Schedule (`pr-poller`, default 15m, overlap `Skip`) runs `PRPollerWorkflow`, which lists visible non-archived repos (`/installation/repositories` for GitHub App auth, `/user/repos` for PAT), filters drafts and allow/deny lists, and uses ETag caching plus a rate-limit floor (`minRateRemaining`, default `100`).
- **One durable workflow per `(PR, label)`**: Each matching label rule maps to a workflow ID `review:<repo>#<pr>:<labelKey>` with its own model, comment marker (`<!-- agentflow-review -->` for `default`, `<!-- agentflow-review:<key> -->` for others), and approval marker (`<!-- agentflow-approval -->` / `<!-- agentflow-approval:<key> -->`).
- **Defense-in-depth isolation**: The orchestrator holds GitHub credentials; the reviewer subprocess runs under `reviewer.IsolatedEnv(...)` (stripping `GITHUB_TOKEN`, `GITHUB_APP_PRIVATE_KEY`, `WEBHOOK_TOKEN`), gets an ephemeral `HOME` and workspace, runs Cursor CLI with read-only permissions (denying `Shell`, `Write`, `WebFetch`), and reaches tools exclusively through the gateway with `${env:GATEWAY_REVIEWER_KEY}` referenced by name rather than written to disk.
- **Stateless tool aggregation**: `agent-gateway` builds a fresh principal-scoped MCP server per request containing only tools permitted by that API key's allowlist, namespaces tools as `<upstream>__<tool>`, returns LLM-visible denial results on policy violations, and records every auth failure, denial, and tool call to JSONL.
- **Traces as a debug projection**: OpenTelemetry is a no-op by default. When enabled, poller traces *link* to review-cycle traces (never parent them), cycle start markers flush early, and both in-process sanitization and the collector strip secrets/diffs/prompts.

---

## 2. Control-Plane Review Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant Sch as Temporal Schedule
    participant Poll as PRPollerWorkflow
    participant GH as GitHub REST API
    participant RevWF as CodeReviewWorkflow
    participant Rev as cursor-reviewer / CLI
    participant GW as agent-gateway (/mcp)

    Sch->>Poll: Trigger every 15m (overlap: Skip)
    Poll->>GH: ListOpenPRs (ETag, rate-limit guard)
    GH-->>Poll: Open PRs + label-matched ReviewTargets
    Poll->>RevWF: LastReviewedTargets (Describe/Query status)
    Note over Poll,RevWF: Falls back to authenticated bot<br/>comment markers when workflow missing
    Poll->>RevWF: StartReviewTargets (SignalWithStart: new-push)
    Note over Poll,RevWF: Poller links OTel traceparent;<br/>review cycle starts a new root trace

    loop Each cycle (re-runs if new-push signal arrives mid-review)
        RevWF->>GH: FetchDiff (canonical PR URL, limit maxDiffBytes+1)
        GH-->>RevWF: Full unified diff
        RevWF->>GH: PrepareFollowUp (find own comment + compare prev...head)
        alt Prior SHA is ancestor & compare succeeds
            GH-->>RevWF: Delta diff + previous findings (reviewKind=delta)
        else First review, force-push, skipped prior, or compare error
            Note over RevWF: Full-diff review
        end
        RevWF->>Rev: RunReviewAgent (10s heartbeats, IsolatedEnv)
        Rev->>GW: Optional MCP tool calls (policy-checked, audited)
        GW-->>Rev: Tool result or denial
        Rev-->>RevWF: JSON verdict {summary, findings} (exit 0/1/2/3)
        RevWF->>GH: PostReview (PATCH/POST marker comment)
        opt approveOnClean == true
            RevWF->>GH: Sync APPROVE / dismiss own stale or dirty approval
        end
    end
```

### Deduplication, Budgets, and Error Semantics

- **Deduplication (`TargetsNeedingReview`)**: A target is queued when `(headSHA, model)` differs from the last reviewed run. A finished diff-budget skip is retried **only** when `review.maxDiffBytes` has strictly increased past the budget recorded in that skip; running or successful reviews are never repeated due to budget changes.
- **Diff budget (`review.maxDiffBytes`, default `500000`)**: `FetchDiff` reads at most `maxDiffBytes + 1` bytes. A body of length `maxDiffBytes + 1` indicates truncation at the fetch cap and is skipped rather than reviewed as a partial diff.
- **Timeouts**: `FetchDiff`, `PrepareFollowUp`, and `PostReview` use a `10m` `StartToCloseTimeout`. `RunReviewAgent` uses `review.activityTimeout` (`15m` default) while setting `CURSOR_REVIEW_TIMEOUT` from `review.reviewerTimeout` (`12m` default), with a validated `>= 1m` margin and `10s` heartbeats (`1m` `HeartbeatTimeout`).
- **Retry classification**: Up to 4 attempts with exponential backoff (`5s` → `2m`). Non-retryable `ApplicationError`s are raised for permanent failures (bad diff URL/401/404, reviewer exit `2`/`3`, invalid stdout JSON, non-rate-limited GitHub 401/403/404/422, partial/invalid App credentials). Rate-limited HTTP 403/429 responses remain retryable across both API calls and App JWT exchanges.

---

## 3. Repository File Map

```mermaid
flowchart LR
    subgraph Entrypoints["cmd/ (Binaries)"]
        E1["gateway/main.go"]
        E2["demo-upstream/main.go"]
        E3["smoke/main.go"]
        E4["orchestrator/main.go"]
        E5["cursor-reviewer/main.go"]
        E6["mock-reviewer/main.go"]
    end

    subgraph GWCore["Gateway Packages"]
        G1["internal/config"]
        G2["internal/policy"]
        G3["internal/audit"]
        G4["internal/upstream"]
        G5["internal/gateway"]
    end

    subgraph OrchCore["Orchestrator Packages"]
        O1["workflow.go & types.go"]
        O2["activities.go & followup.go"]
        O3["poller.go & operator.go"]
        O4["github.go & github_auth.go"]
        O5["config.go, labels.go, trace.go"]
    end

    subgraph Shared["Cross-Cutting"]
        S1["internal/reviewer"]
        S2["internal/telemetry"]
    end

    E1 --> G5 & G1 & G3 & G4 & S2
    E4 --> O1 & O2 & O3 & O4 & O5 & S2
    E5 --> S1 & S2
    G5 --> G2 & G3 & G4 & S2
    O2 --> S1 & O4 & S2
    O3 --> O4 & O5 & S2
```

| Architecture Area | Files | Responsibility |
|---|---|---|
| **Gateway binary & test harness** | `cmd/gateway/main.go`, `cmd/demo-upstream/main.go`, `cmd/smoke/main.go` | HTTP server lifecycle & graceful shutdown; bundled stdio MCP server (`echo`, `current_time`, `sha256`, `generate_uuid`); end-to-end auth/policy smoke test |
| **Gateway config & env** | `internal/config/config.go`, `config_test.go`, `gateway.config.json` | Schema, `${VAR}` env substitution, port bounds, unique API keys & upstream names |
| **Policy & namespacing** | `internal/policy/policy.go` | `"*"`, `"<upstream>:*"`, `"<upstream>:<tool>"` matching; `<upstream>__<tool>` join/parse |
| **Audit logging** | `internal/audit/audit.go` | Thread-safe JSONL writer for `tool_call`, `policy_denied`, `auth_failed` events |
| **Upstream MCP manager** | `internal/upstream/manager.go`, `manager_test.go` | Concurrent stdio/HTTP client connections, cloning header transport, per-upstream 15s tool cache with short failure backoff |
| **Gateway HTTP / MCP server** | `internal/gateway/gateway.go`, `gateway_test.go` | Constant-time bearer auth, `/mcp`, `/healthz`, `/`, per-principal MCP server & denial middleware |
| **Orchestrator binary & operator** | `cmd/orchestrator/main.go`, `internal/orchestrator/operator.go`, `operator_test.go` | Worker startup, schedule creation, `GET /healthz` & `GET /reviews`, `trigger-poller` & `retry-skipped` CLI |
| **Orchestrator config & labels** | `internal/orchestrator/config.go`, `labels.go`, `*_test.go`, `orchestrator.config.json` | Timeout/budget/worker validation, label-to-model rules, env overrides, workflow ID & comment/approval markers |
| **Workflow & domain types** | `internal/orchestrator/workflow.go`, `types.go`, `workflow_test.go` | `CodeReviewWorkflow` loop, `new-push` signal draining, `status` query, `CleanForApproval`, fresh per-cycle result structs |
| **Activities & delta re-review** | `internal/orchestrator/activities.go`, `followup.go`, `diffbudget_test.go`, `activities_test.go`, `followup_test.go` | `FetchDiff` (canonical URL, `max+1` cap), `PrepareFollowUp` (ancestor compare & fallback), `RunReviewAgent` (env isolation, heartbeats, exit-code mapping), `PostReview` (file/GitHub sinks & approval sync) |
| **GitHub client & auth** | `internal/orchestrator/github.go`, `github_auth.go`, `*_test.go` | ETag conditional GETs, pagination, rate-limit classification, trusted bot comment/review matching, RS256 App JWT & installation token caching with PAT fallback |
| **PR poller** | `internal/orchestrator/poller.go`, `poller_test.go` | `PRPollerWorkflow`, Temporal Schedule upsert, repo discovery, dedupe & budget-skip retry rules, `SignalWithStart` |
| **Reviewer subprocess** | `cmd/cursor-reviewer/main.go`, `cmd/mock-reviewer/main.go`, `internal/reviewer/reviewer.go`, `reviewer_test.go` | Prompt construction (full vs delta), `IsolatedEnv`, ephemeral workspace + `.cursor/{cli,mcp}.json`, CLI invocation, envelope/verdict JSON extraction & validation |
| **Observability & redaction** | `internal/telemetry/{telemetry,spans,attrs,context,errors,interceptor,redaction,testutil}.go`, `telemetry_test.go`, `internal/orchestrator/trace.go` | OTLP HTTP/gRPC init (no-op default), span helpers & cycle links, W3C `TRACEPARENT` propagation, error taxonomy, secret/key redaction, Temporal & HTTP interceptors |
| **Deployment & packaging** | `Dockerfile`, `deploy/k8s/*.yaml`, `deploy/k8s/*.json`, `deploy/systemd/*.service` | Multi-stage image bundling all 5 Go binaries + Cursor CLI; k8s Deployments/Services/OTel collector; single-host systemd units |
| **Documentation & sample data** | `README.md`, `agent.md`, `docs/{architecture,tracing,tracing-span-design,eval-runner-plan}.md`, `reviews/alice_widgets-pr42.json` | Operator guide, agent guide, architecture & tracing docs, design proposals, sample file-sink output |
