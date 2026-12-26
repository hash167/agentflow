package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"agent-gateway/internal/reviewer"
	"agent-gateway/internal/telemetry"
)

var githubRepoRe = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

type Activities struct {
	Review ReviewConfig
	Poller PollerConfig
	// Temporal is used by the poller activities to read per-PR workflow
	// state and to signal-with-start reviews. Optional otherwise.
	Temporal  TemporalClient
	TaskQueue string

	ghOnce sync.Mutex
	gh     *GitHubClient
	auth   TokenProvider
}

func (a *Activities) tokenProvider() (TokenProvider, error) {
	a.ghOnce.Lock()
	defer a.ghOnce.Unlock()
	if a.auth != nil {
		return a.auth, nil
	}
	provider, err := githubAuthFromEnv(a.apiBase())
	if err != nil {
		return nil, err
	}
	a.auth = provider
	return provider, nil
}

// github returns a shared client (shared so ETags persist across poll runs).
func (a *Activities) github() (*GitHubClient, error) {
	a.ghOnce.Lock()
	defer a.ghOnce.Unlock()
	if a.auth == nil {
		provider, err := githubAuthFromEnv(a.apiBase())
		if err != nil {
			return nil, err
		}
		a.auth = provider
	}
	if a.gh == nil {
		a.gh = NewGitHubClientWithProvider(a.Review.Sink.APIBase, a.auth)
	}
	return a.gh, nil
}

func (a *Activities) apiBase() string {
	if a.Review.Sink.APIBase != "" {
		return strings.TrimRight(a.Review.Sink.APIBase, "/")
	}
	return "https://api.github.com"
}

func (a *Activities) authorizeGitHubRequest(ctx context.Context, req *http.Request) error {
	provider, err := a.tokenProvider()
	if err != nil {
		return err
	}
	token, err := provider.Token(ctx)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return nil
}

func (a *Activities) canonicalGitHubDiffURL(repo string, pr int) string {
	return fmt.Sprintf("%s/repos/%s/pulls/%d", a.apiBase(), repo, pr)
}

// resolveDiffURL returns the URL FetchDiff should download. GitHub API URLs
// and the github sink always use the PR identified by repo/prNumber so a
// caller-supplied diffUrl cannot redirect GITHUB_TOKEN at another repository.
func (a *Activities) resolveDiffURL(request ReviewRequest) (string, bool, error) {
	raw := strings.TrimSpace(request.DiffURL)
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", false, temporal.NewNonRetryableApplicationError("diffUrl must be an absolute http(s) URL", "DiffFetchPermanent", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", false, temporal.NewNonRetryableApplicationError("diffUrl must be an absolute http(s) URL", "DiffFetchPermanent", nil)
	}
	api, err := url.Parse(a.apiBase() + "/")
	if err != nil {
		return "", false, err
	}
	githubAPI := strings.EqualFold(parsed.Host, api.Host) || a.Review.Sink.Type == "github"
	if !githubAPI {
		return raw, false, nil
	}
	if !githubRepoRe.MatchString(request.Repo) || request.PRNumber <= 0 {
		return "", false, temporal.NewNonRetryableApplicationError("repo and prNumber are required to fetch a GitHub diff", "DiffFetchPermanent", nil)
	}
	return a.canonicalGitHubDiffURL(request.Repo, request.PRNumber), true, nil
}

// FetchDiff downloads the unified diff for a review request.
func (a *Activities) FetchDiff(ctx context.Context, request ReviewRequest) (diff string, err error) {
	c := activityCorr(ctx, corr(request))
	telemetry.RecordAttemptStarted(ctx, "FetchDiff", c, attemptAttrs(ctx)...)
	ctx, span := startSpanLinked(ctx, telemetry.SpanDiffFetch, request.TraceLink, c)
	defer func() {
		if err != nil {
			telemetry.End(span, err, "")
			telemetry.RecordAttemptFinished(ctx, "FetchDiff", telemetry.OutcomeFailed, telemetry.Classify(err, ""), c, attemptAttrs(ctx)...)
			return
		}
		telemetry.End(span, nil, "")
		telemetry.RecordAttemptFinished(ctx, "FetchDiff", "", "", c, attemptAttrs(ctx)...)
	}()

	diffURL, attachToken, err := a.resolveDiffURL(request)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, diffURL, nil)
	if err != nil {
		return "", err
	}
	// GitHub API PR URLs need the token and the diff media type.
	if attachToken {
		if err := a.authorizeGitHubRequest(ctx, req); err != nil {
			return "", err
		}
		req.Header.Set("Accept", "application/vnd.github.diff")
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	if attachToken && response.StatusCode == http.StatusUnauthorized {
		response.Body.Close()
		if provider, perr := a.tokenProvider(); perr == nil && provider.AppAuth() {
			provider.Invalidate()
			retry, rerr := http.NewRequestWithContext(ctx, http.MethodGet, diffURL, nil)
			if rerr != nil {
				return "", rerr
			}
			if err := a.authorizeGitHubRequest(ctx, retry); err != nil {
				return "", err
			}
			retry.Header.Set("Accept", "application/vnd.github.diff")
			response, err = http.DefaultClient.Do(retry)
			if err != nil {
				return "", err
			}
		} else {
			err := fmt.Errorf("fetching diff from %s: HTTP %d", diffURL, http.StatusUnauthorized)
			return "", temporal.NewNonRetryableApplicationError(err.Error(), "DiffFetchPermanent", nil)
		}
	}
	defer response.Body.Close()
	span.SetAttributes(attribute.Int(telemetry.AttrHTTPStatus, response.StatusCode))
	if response.StatusCode != http.StatusOK {
		err := fmt.Errorf("fetching diff from %s: HTTP %d", diffURL, response.StatusCode)
		switch response.StatusCode {
		case http.StatusUnauthorized, http.StatusNotFound:
			return "", temporal.NewNonRetryableApplicationError(err.Error(), "DiffFetchPermanent", nil)
		}
		return "", err
	}
	// Stop one byte past the budget. That extra byte is a cap, not the
	// remote object's size: a longer response must be skipped, never reviewed
	// as if this prefix were the full diff.
	body, err := io.ReadAll(io.LimitReader(response.Body, diffFetchLimit(a.Review.MaxDiffBytes)))
	if err != nil {
		return "", err
	}
	truncated := int64(len(body)) > int64(a.Review.MaxDiffBytes)
	span.SetAttributes(
		attribute.Int(telemetry.AttrDiffBytes, len(body)),
		attribute.Int(telemetry.AttrDiffFiles, diffFileCount(string(body))),
		attribute.String(telemetry.AttrDiffSHA256, diffSHA256(string(body))),
		attribute.Bool(telemetry.AttrDiffTruncated, truncated),
		attribute.Bool(telemetry.AttrDiffOverBudget, truncated),
	)
	return string(body), nil
}

// diffFetchLimit is the most FetchDiff will read. The extra byte distinguishes
// "fits in the budget" from "stopped early".
func diffFetchLimit(maxDiffBytes int) int64 {
	return int64(maxDiffBytes) + 1
}

// diffOverBudget explains why a diff must not be reviewed, or returns "" when
// it fits. A length of max+1 is the fetch cap (the full size may be larger).
// A greater length is an inline body whose real size is known.
func diffOverBudget(diff string, maxDiffBytes int) string {
	n := len(diff)
	if n <= maxDiffBytes {
		return ""
	}
	if n == maxDiffBytes+1 {
		return fmt.Sprintf("diff exceeds the %d byte budget (read %d bytes, the fetch cap; full size may be larger; truncated diff not reviewed)", maxDiffBytes, n)
	}
	return fmt.Sprintf("diff is %d bytes, over the %d byte budget", n, maxDiffBytes)
}

// budgetSkipPatterns match the budget number embedded in diffOverBudget and in
// comments posted by older builds ("over the N byte budget").
var budgetSkipPatterns = []*regexp.Regexp{
	regexp.MustCompile(`over the ([0-9]+) byte budget`),
	regexp.MustCompile(`exceeds the ([0-9]+) byte budget`),
}

// budgetSkipLimit returns the maxDiffBytes that produced a diff-budget skip,
// or 0 when text is not one. Other skip reasons, including an empty diff,
// return 0.
func budgetSkipLimit(text string) int {
	for _, re := range budgetSkipPatterns {
		m := re.FindStringSubmatch(text)
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err == nil && n > 0 {
			return n
		}
	}
	return 0
}

type reviewerInput struct {
	Repo             string          `json:"repo"`
	PRNumber         int             `json:"prNumber"`
	Title            string          `json:"title"`
	Diff             string          `json:"diff"`
	Model            string          `json:"model,omitempty"`
	ReviewKind       string          `json:"reviewKind,omitempty"`
	PreviousHeadSHA  string          `json:"previousHeadSha,omitempty"`
	PreviousFindings []ReviewFinding `json:"previousFindings,omitempty"`
	FullDiff         string          `json:"fullDiff,omitempty"`
}

// RunReviewAgent executes the configured reviewer command (the headless agent
// CLI in production, the bundled mock here) and parses its JSON verdict.
func (a *Activities) RunReviewAgent(ctx context.Context, request ReviewRequest) (result ReviewResult, err error) {
	result = ReviewResult{
		Repo:           request.Repo,
		PRNumber:       request.PRNumber,
		HeadSHA:        request.HeadSHA,
		Findings:       []ReviewFinding{},
		LabelKey:       request.LabelKey,
		Label:          request.Label,
		Model:          request.Model,
		ApproveOnClean: request.ApproveOnClean,
	}
	c := activityCorr(ctx, corr(request))
	attemptExtra := attemptAttrs(ctx)
	if prev := previousAttemptOutcome(ctx); prev != "" {
		attemptExtra = append(attemptExtra, attribute.String(telemetry.AttrPreviousOutcome, prev))
	}
	telemetry.RecordAttemptStarted(ctx, "RunReviewAgent", c, attemptExtra...)

	timeout, _, _ := a.Review.Timeouts()
	reviewerCmd := a.Review.ReviewerCommandFor(request.LabelKey)
	provider := a.Review.ReviewerBackendFor(request.LabelKey)
	reviewDiff := request.Diff
	if request.ReviewKind == ReviewKindDelta {
		reviewDiff = request.DeltaDiff
	}
	ctx, invoke := startSpanLinked(ctx, telemetry.SpanInvokeAgent, request.TraceLink, c,
		attribute.String(telemetry.AttrGenAIOp, "invoke_agent"),
		attribute.String(telemetry.AttrGenAIProvider, provider),
		attribute.String(telemetry.AttrPromptHash, reviewer.PromptTemplateHash()),
		attribute.String(telemetry.AttrPromptVersion, reviewer.PromptTemplateVersion),
		attribute.String(telemetry.AttrReviewerVersion, telemetry.ServiceVersion),
		attribute.String(telemetry.AttrConfigHash, a.Review.Hash()),
		attribute.Int(telemetry.AttrReviewerTimeoutS, int(timeout.Seconds())),
		attribute.Int(telemetry.AttrDiffBytes, len(reviewDiff)),
		attribute.String(telemetry.AttrDiffSHA256, diffSHA256(reviewDiff)),
	)
	var stderrTail string
	defer func() {
		outcome := telemetry.OutcomeFor(err, stderrTail, result.Skipped, len(result.Findings), err == nil)
		telemetry.SetOutcome(invoke, outcome, telemetry.Classify(err, stderrTail), result.Skipped)
		telemetry.End(invoke, err, stderrTail)
		telemetry.RecordAttemptFinished(ctx, "RunReviewAgent", outcome, telemetry.Classify(err, stderrTail), c, attemptExtra...)
	}()

	if reason := diffOverBudget(reviewDiff, a.Review.MaxDiffBytes); reason != "" {
		result.Skipped = reason
		result.Summary = "Review skipped: " + result.Skipped
		invoke.SetAttributes(attribute.Bool(telemetry.AttrDiffOverBudget, true))
		return result, nil
	}
	if strings.TrimSpace(reviewDiff) == "" && request.ReviewKind != ReviewKindDelta {
		result.Skipped = "empty diff"
		result.Summary = "Review skipped: empty diff"
		return result, nil
	}

	// Heartbeat while the agent runs so Temporal can distinguish a slow
	// review from a dead worker.
	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	startedAt := time.Now()
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		n := 0
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				n++
				activity.RecordHeartbeat(ctx, "reviewing")
				telemetry.HeartbeatEvent(invoke, n, startedAt)
			}
		}
	}()

	_, prep := startSpan(ctx, telemetry.SpanReviewerPrepare, c)
	payload := reviewerInput{
		Repo:     request.Repo,
		PRNumber: request.PRNumber,
		Title:    request.Title,
		Diff:     request.Diff,
		Model:    request.Model,
	}
	if request.ReviewKind == ReviewKindDelta {
		payload.Diff = request.DeltaDiff
		payload.ReviewKind = ReviewKindDelta
		payload.PreviousHeadSHA = request.PreviousHeadSHA
		payload.PreviousFindings = request.PreviousFindings
		// The full diff is optional context. Drop it when it is over budget so
		// a follow-up cannot smuggle a truncated or oversized body to the reviewer.
		if diffOverBudget(request.Diff, a.Review.MaxDiffBytes) == "" {
			payload.FullDiff = request.Diff
		}
	}
	input, err := json.Marshal(payload)
	telemetry.End(prep, err, "")
	if err != nil {
		return result, err
	}

	if len(reviewerCmd) == 0 {
		return result, temporal.NewNonRetryableApplicationError("reviewer command is empty", "ReviewerPermanentError", nil)
	}
	ctx, sub := startSpan(ctx, telemetry.SpanReviewerSubproc, c)
	cmd := exec.CommandContext(ctx, reviewerCmd[0], reviewerCmd[1:]...)
	cmd.Stdin = bytes.NewReader(input)
	var extraEnv []string
	var baseEnv []string
	if provider == telemetry.ProviderAntigravity {
		if a.Review.ReviewerTimeout != "" {
			extraEnv = append(extraEnv, "ANTIGRAVITY_REVIEW_TIMEOUT="+a.Review.ReviewerTimeout)
		}
		if request.Model != "" {
			extraEnv = append(extraEnv, "ANTIGRAVITY_REVIEW_MODEL="+request.Model)
		}
		baseEnv = reviewer.IsolatedAntigravityEnv(extraEnv...)
	} else {
		if a.Review.ReviewerTimeout != "" {
			// Config wins over the pod env so one file controls both timeouts.
			extraEnv = append(extraEnv, "CURSOR_REVIEW_TIMEOUT="+a.Review.ReviewerTimeout)
		}
		if request.Model != "" {
			// Per-workflow model (also in the stdin payload).
			extraEnv = append(extraEnv, "CURSOR_REVIEW_MODEL="+request.Model)
		}
		baseEnv = reviewer.IsolatedEnv(extraEnv...)
	}
	// Never inherit orchestrator secrets (GITHUB_TOKEN, WEBHOOK_TOKEN, ...) or another backend's API keys.
	cmd.Env = telemetry.ChildEnv(baseEnv, ctx, filepath.Base(reviewerCmd[0]))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// SIGTERM first so cursor-reviewer can tear down the CLI process group;
	// WaitDelay then escalates to SIGKILL of the reviewer itself.
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	cmd.WaitDelay = 10 * time.Second
	var stderr bytes.Buffer
	cmd.Stderr = io.MultiWriter(os.Stderr, &tailBuffer{buf: &stderr, max: 2048})
	output, err := cmd.Output()
	stderrTail = stderr.String()
	if cmd.Process != nil {
		sub.SetAttributes(attribute.Int(telemetry.AttrProcessPID, cmd.Process.Pid))
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		sub.SetAttributes(attribute.Int(telemetry.AttrProcessExit, exitErr.ExitCode()))
		class := "agent_failed"
		switch exitErr.ExitCode() {
		case ReviewerExitBadInput:
			class = "bad_input"
		case ReviewerExitInvalidOutput:
			class = "invalid_output"
		case ReviewerExitUsageLimit:
			class = "usage_limit"
		}
		if ctx.Err() != nil {
			class = "killed"
		}
		sub.SetAttributes(
			attribute.String(telemetry.AttrReviewerExitClass, class),
			attribute.String(telemetry.AttrReviewerStderr, telemetry.SafeStderr(stderrTail)),
		)
	} else if err == nil {
		sub.SetAttributes(attribute.String(telemetry.AttrReviewerExitClass, "ok"), attribute.Int(telemetry.AttrProcessExit, 0))
	}
	telemetry.End(sub, err, stderrTail)
	if err != nil {
		if ctx.Err() == nil {
			if reviewerHitUsageLimit(err, stderrTail) {
				// Usage/quota limits do not recover within Temporal's retry
				// window; retrying immediately only multiplies Node.js cold starts.
				return result, temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("reviewer usage limit: %s", telemetry.SafeStderr(strings.TrimSpace(stderrTail))),
					ReviewerUsageLimitError, err, request.Model, provider)
			}
			if errors.As(err, &exitErr) {
				switch exitErr.ExitCode() {
				case ReviewerExitBadInput, ReviewerExitInvalidOutput:
					// Permanent: retrying the same diff will not fix the input or
					// the reviewer's configuration, so fail fast.
					return result, temporal.NewNonRetryableApplicationError(
						fmt.Sprintf("reviewer exited %d: %s", exitErr.ExitCode(), telemetry.SafeStderr(strings.TrimSpace(stderrTail))),
						"ReviewerPermanentError", err)
				}
			}
		}
		return result, fmt.Errorf("reviewer command failed: %w (stderr: %s)", err, telemetry.SafeStderr(strings.TrimSpace(stderrTail)))
	}

	_, parse := startSpan(ctx, telemetry.SpanReviewerParse, c, attribute.String(telemetry.AttrParseStage, "envelope"))
	var verdict struct {
		Summary  string          `json:"summary"`
		Findings []ReviewFinding `json:"findings"`
	}
	if err := json.Unmarshal(output, &verdict); err != nil {
		parse.SetAttributes(attribute.String(telemetry.AttrParseStage, "envelope"))
		telemetry.End(parse, err, "")
		return result, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("reviewer produced invalid JSON: %v", err),
			"ReviewerInvalidJSON", err)
	}
	result.Summary = verdict.Summary
	if verdict.Findings != nil {
		result.Findings = verdict.Findings
	}
	parse.SetAttributes(
		attribute.String(telemetry.AttrParseStage, "validate"),
		attribute.Int(telemetry.AttrFindingsCount, len(result.Findings)),
	)
	for _, f := range result.Findings {
		parse.AddEvent("agentflow.finding", trace.WithAttributes(
			attribute.String("agentflow.finding.file", f.File),
			attribute.Int("agentflow.finding.line", f.Line),
			attribute.String("agentflow.finding.severity", f.Severity),
		))
	}
	telemetry.End(parse, nil, "")
	return result, nil
}

func (a *Activities) postToFile(result ReviewResult) error {
	if err := os.MkdirAll(a.Review.Sink.Dir, 0o755); err != nil {
		return err
	}
	name := fmt.Sprintf("%s-pr%d.json", strings.ReplaceAll(result.Repo, "/", "_"), result.PRNumber)
	if result.LabelKey != "" {
		name = fmt.Sprintf("%s-pr%d-%s.json", strings.ReplaceAll(result.Repo, "/", "_"), result.PRNumber, result.LabelKey)
	}
	payload, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(a.Review.Sink.Dir, name), append(payload, '\n'), 0o644)
}

func (a *Activities) postToGitHub(ctx context.Context, result ReviewResult) error {
	gh, err := a.github()
	if err != nil {
		return err
	}
	url, created, err := gh.UpsertReviewComment(ctx, result.Repo, result.PRNumber, MarkerFor(result.LabelKey), formatComment(result))
	if err != nil {
		return asTemporalError(err)
	}
	action := "updated"
	if created {
		action = "created"
	}
	log.Printf("[orchestrator] review comment %s: %s#%d [%s %s] %s", action, result.Repo, result.PRNumber, result.LabelKey, result.Model, url)
	if !result.ApproveOnClean {
		return nil
	}
	if err := a.syncGitHubApproval(ctx, gh, result); err != nil {
		return asTemporalError(err)
	}
	return nil
}

// syncGitHubApproval submits or dismisses AgentFlow's APPROVE review for
// this label. Human reviews and other labels' approvals are left alone.
func (a *Activities) syncGitHubApproval(ctx context.Context, gh *GitHubClient, result ReviewResult) error {
	reviews, err := gh.ListPRReviews(ctx, result.Repo, result.PRNumber)
	if err != nil {
		return err
	}
	login, err := gh.authenticatedLogin(ctx)
	if err != nil {
		return err
	}
	if result.CleanForApproval() {
		if result.HeadSHA == "" {
			return nil
		}
		for _, review := range reviews {
			if isAgentFlowApproval(review, result.LabelKey, login) && strings.EqualFold(review.CommitID, result.HeadSHA) {
				log.Printf("[orchestrator] approval already present: %s#%d [%s] %s", result.Repo, result.PRNumber, result.LabelKey, shortSHA(result.HeadSHA))
				return nil
			}
		}
		stale := fmt.Sprintf("AgentFlow reviewed a newer commit `%s`.", shortSHA(result.HeadSHA))
		for _, review := range reviews {
			if !isAgentFlowApproval(review, result.LabelKey, login) || strings.EqualFold(review.CommitID, result.HeadSHA) {
				continue
			}
			if err := gh.DismissPRReview(ctx, result.Repo, result.PRNumber, review.ID, stale); err != nil {
				return err
			}
			log.Printf("[orchestrator] dismissed stale approval %d on %s#%d [%s]", review.ID, result.Repo, result.PRNumber, result.LabelKey)
		}
		if err := gh.SubmitPRApproval(ctx, result.Repo, result.PRNumber, result.HeadSHA, formatApprovalBody(result)); err != nil {
			return err
		}
		log.Printf("[orchestrator] approved %s#%d [%s %s] %s", result.Repo, result.PRNumber, result.LabelKey, result.Model, shortSHA(result.HeadSHA))
		return nil
	}
	reason := "has warnings/errors"
	if result.Skipped != "" {
		reason = "was skipped"
	}
	message := fmt.Sprintf("AgentFlow review of commit `%s` %s.", shortSHA(result.HeadSHA), reason)
	for _, review := range reviews {
		if !isAgentFlowApproval(review, result.LabelKey, login) {
			continue
		}
		if err := gh.DismissPRReview(ctx, result.Repo, result.PRNumber, review.ID, message); err != nil {
			return err
		}
		log.Printf("[orchestrator] dismissed approval %d on %s#%d [%s]: %s", review.ID, result.Repo, result.PRNumber, result.LabelKey, message)
	}
	return nil
}

func (a *Activities) PostReview(ctx context.Context, result ReviewResult) (err error) {
	req := ReviewRequest{Repo: result.Repo, PRNumber: result.PRNumber, HeadSHA: result.HeadSHA, LabelKey: result.LabelKey, Label: result.Label, Model: result.Model}
	c := activityCorr(ctx, corr(req))
	telemetry.RecordAttemptStarted(ctx, "PostReview", c, attemptAttrs(ctx)...)
	ctx, span := startSpan(ctx, telemetry.SpanCommentUpsert, c,
		attribute.String(telemetry.AttrSink, a.Review.Sink.Type),
		attribute.String(telemetry.AttrCommentMarker, MarkerFor(result.LabelKey)),
	)
	defer func() {
		outcome := telemetry.OutcomeFor(err, "", result.Skipped, len(result.Findings), err == nil)
		if err == nil {
			telemetry.RecordCycleFinished(ctx, c, outcome, "", attribute.Int(telemetry.AttrFindingsCount, len(result.Findings)))
		}
		telemetry.End(span, err, "")
		telemetry.RecordAttemptFinished(ctx, "PostReview", outcome, telemetry.Classify(err, ""), c, attemptAttrs(ctx)...)
	}()
	switch a.Review.Sink.Type {
	case "file":
		span.SetAttributes(attribute.String(telemetry.AttrCommentAction, "created"))
		return a.postToFile(result)
	case "github":
		e := a.postToGitHub(ctx, result)
		if e == nil {
			span.SetAttributes(attribute.String(telemetry.AttrCommentAction, "upserted"))
		}
		return e
	default:
		return fmt.Errorf("unknown sink type %q", a.Review.Sink.Type)
	}
}

// Reviewer exit codes with permanent meaning (see cmd/cursor-reviewer).
const (
	ReviewerExitBadInput      = 2
	ReviewerExitInvalidOutput = 3
	ReviewerExitUsageLimit    = 4
)

// ReviewerUsageLimitError is the Temporal application-error type for a
// reviewer usage, quota, or credit limit. The poller circuit breaker keys
// off this type in workflow failure history.
const ReviewerUsageLimitError = "ReviewerUsageLimit"

func reviewerHitUsageLimit(err error, stderrTail string) bool {
	if telemetry.Classify(err, stderrTail) == telemetry.ClassUsageLimit {
		return true
	}
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr) && exitErr.ExitCode() == ReviewerExitUsageLimit
}

// tailBuffer keeps at most max bytes (the latest) for error messages.
type tailBuffer struct {
	buf *bytes.Buffer
	max int
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.buf.Write(p)
	if extra := t.buf.Len() - t.max; extra > 0 {
		t.buf.Next(extra)
	}
	return len(p), nil
}
