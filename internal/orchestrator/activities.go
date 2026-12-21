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

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"agent-gateway/internal/reviewer"
)

var githubRepoRe = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

type Activities struct {
	Review ReviewConfig
	Poller PollerConfig
	// Temporal is used by the poller activities to read per-PR workflow
	// state and to signal-with-start reviews. Optional otherwise.
	Temporal  client.Client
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
func (a *Activities) FetchDiff(ctx context.Context, request ReviewRequest) (string, error) {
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
func (a *Activities) RunReviewAgent(ctx context.Context, request ReviewRequest) (ReviewResult, error) {
	result := ReviewResult{
		Repo:           request.Repo,
		PRNumber:       request.PRNumber,
		HeadSHA:        request.HeadSHA,
		Findings:       []ReviewFinding{},
		LabelKey:       request.LabelKey,
		Label:          request.Label,
		Model:          request.Model,
		ApproveOnClean: request.ApproveOnClean,
	}

	reviewDiff := request.Diff
	if request.ReviewKind == ReviewKindDelta {
		reviewDiff = request.DeltaDiff
	}
	if reason := diffOverBudget(reviewDiff, a.Review.MaxDiffBytes); reason != "" {
		result.Skipped = reason
		result.Summary = "Review skipped: " + result.Skipped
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
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, "reviewing")
			}
		}
	}()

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
	if err != nil {
		return result, err
	}

	cmd := exec.CommandContext(ctx, a.Review.ReviewerCommand[0], a.Review.ReviewerCommand[1:]...)
	cmd.Stdin = bytes.NewReader(input)
	var extraEnv []string
	if a.Review.ReviewerTimeout != "" {
		// Config wins over the pod env so one file controls both timeouts.
		extraEnv = append(extraEnv, "CURSOR_REVIEW_TIMEOUT="+a.Review.ReviewerTimeout)
	}
	if request.Model != "" {
		// Per-workflow model (also in the stdin payload).
		extraEnv = append(extraEnv, "CURSOR_REVIEW_MODEL="+request.Model)
	}
	// Never inherit orchestrator secrets (GITHUB_TOKEN, WEBHOOK_TOKEN, ...).
	cmd.Env = reviewer.IsolatedEnv(extraEnv...)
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
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && ctx.Err() == nil {
			switch exitErr.ExitCode() {
			case ReviewerExitBadInput, ReviewerExitInvalidOutput:
				// Permanent: retrying the same diff will not fix the input or
				// the reviewer's configuration, so fail fast.
				return result, temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("reviewer exited %d: %s", exitErr.ExitCode(), strings.TrimSpace(stderr.String())),
					"ReviewerPermanentError", err)
			}
		}
		return result, fmt.Errorf("reviewer command failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	var verdict struct {
		Summary  string          `json:"summary"`
		Findings []ReviewFinding `json:"findings"`
	}
	if err := json.Unmarshal(output, &verdict); err != nil {
		return result, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("reviewer produced invalid JSON: %v (output: %.200s)", err, output),
			"ReviewerInvalidJSON", err)
	}
	result.Summary = verdict.Summary
	if verdict.Findings != nil {
		result.Findings = verdict.Findings
	}
	return result, nil
}

// PostReview delivers the result to the configured sink.
func (a *Activities) PostReview(ctx context.Context, result ReviewResult) error {
	switch a.Review.Sink.Type {
	case "file":
		return a.postToFile(result)
	case "github":
		return a.postToGitHub(ctx, result)
	default:
		return fmt.Errorf("unknown sink type %q", a.Review.Sink.Type)
	}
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

// Reviewer exit codes with permanent meaning (see cmd/cursor-reviewer).
const (
	ReviewerExitBadInput      = 2
	ReviewerExitInvalidOutput = 3
)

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
