package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"agent-gateway/internal/telemetry"
)

// PollerConfig drives the PR poller: a Temporal Schedule that periodically
// lists open PRs and starts reviews for new head SHAs (no public webhook).
type PollerConfig struct {
	Enabled    bool   `json:"enabled"`
	ScheduleID string `json:"scheduleId"` // default "pr-poller"
	Interval   string `json:"interval"`   // Go duration, default "15m"
	Owner      string `json:"owner"`      // default "hash167"
	// Repos, if set, is an allowlist of repo names ("name" or "owner/name").
	Repos []string `json:"repos,omitempty"`
	// ExcludeRepos is a denylist applied after the allowlist.
	ExcludeRepos  []string `json:"excludeRepos,omitempty"`
	IncludeDrafts bool     `json:"includeDrafts"` // default true
	// MinRateRemaining stops listing when GitHub's remaining quota drops
	// below this value (default 100).
	MinRateRemaining int `json:"minRateRemaining,omitempty"`
	// UsageLimitCooldown is how long the poller skips launching reviews for a
	// model/backend after a ReviewerUsageLimit failure. Default "1h".
	UsageLimitCooldown string `json:"usageLimitCooldown,omitempty"`
}

func (p PollerConfig) IntervalDuration() (time.Duration, error) {
	d, err := time.ParseDuration(p.Interval)
	if err != nil || d < time.Minute {
		return 0, fmt.Errorf("poller.interval must be a Go duration >= 1m, got %q", p.Interval)
	}
	return d, nil
}

// PRInfo is one open PR as seen by the poller.
type PRInfo struct {
	Repo     string   `json:"repo"`
	PRNumber int      `json:"prNumber"`
	Title    string   `json:"title,omitempty"`
	HeadSHA  string   `json:"headSha"`
	Draft    bool     `json:"draft,omitempty"`
	Labels   []string `json:"labels,omitempty"`
}

// ReviewTarget is one (PR, label rule) pair: a PR with both review labels
// yields two targets, each with its own workflow, model and comment.
type ReviewTarget struct {
	PRInfo
	LabelKey string `json:"labelKey"`
	Label    string `json:"label"`
	Model    string `json:"model"`
	Backend  string `json:"backend,omitempty"`
}

func (t ReviewTarget) Key() string { return ReviewWorkflowID(t.Repo, t.PRNumber, t.LabelKey) }

// Reviewed is the last (head SHA, model) reviewed or started for a target.
// SkipBudget is non-zero only when that attempt finished as a diff-budget
// skip under that many bytes. Phase is set from a workflow query; a comment
// fallback leaves it empty.
type Reviewed struct {
	HeadSHA    string `json:"headSha"`
	Model      string `json:"model"`
	SkipBudget int    `json:"skipBudget,omitempty"`
	Phase      string `json:"phase,omitempty"`
}

// PollSummary is the PRPollerWorkflow result (also logged).
type PollSummary struct {
	Repos     []string `json:"repos"`
	OpenPRs   int      `json:"openPRs"`
	Unlabeled int      `json:"unlabeled"` // open PRs without a review label (skipped)
	Targets   int      `json:"targets"`   // (PR, label) pairs considered
	Triggered []string `json:"triggered"`
	Unchanged int      `json:"unchanged"`
	// SkippedUsageLimit is how many targets were not launched because their
	// model/backend is inside a usage-limit cooldown.
	SkippedUsageLimit int `json:"skippedUsageLimit,omitempty"`
	// Deferred is how many targets were left for the next poll because their
	// model/backend probe workflow was still running at the probe wait cap.
	Deferred int `json:"deferred,omitempty"`
}

// ListOpenPRsResult is returned by the ListOpenPRs activity.
type ListOpenPRsResult struct {
	Repos   []string       `json:"repos"`
	PRs     []PRInfo       `json:"prs"`
	Targets []ReviewTarget `json:"targets"`
	// MaxDiffBytes is the worker's review budget at poll time. The workflow
	// uses it to decide whether a finished diff-budget skip may run once more.
	MaxDiffBytes int `json:"maxDiffBytes"`
}

// TargetsForPRs applies label gating: unlabeled PRs produce no targets.
func TargetsForPRs(prs []PRInfo, rules []LabelRule) []ReviewTarget {
	out := []ReviewTarget{}
	for _, pr := range prs {
		for _, r := range MatchLabels(rules, pr.Labels) {
			out = append(out, ReviewTarget{PRInfo: pr, LabelKey: r.Key, Label: r.Label, Model: r.Model, Backend: r.ReviewerBackend})
		}
	}
	return out
}

// TargetsNeedingReview is the dedupe rule. A target is reviewed when its
// (head SHA, model) is new. A finished diff-budget skip of the same head and
// model is reviewed once more only when maxDiffBytes is strictly greater than
// the budget that produced the skip. The same budget does not retry. An
// in-progress review (any phase other than done) is left alone. A successful
// review is not repeated because the budget later grew.
func TargetsNeedingReview(targets []ReviewTarget, last map[string]Reviewed, maxDiffBytes int) []ReviewTarget {
	var out []ReviewTarget
	for _, t := range targets {
		if t.HeadSHA == "" {
			continue
		}
		prev, ok := last[t.Key()]
		if ok && prev.HeadSHA != "" &&
			strings.EqualFold(prev.HeadSHA, t.HeadSHA) && strings.EqualFold(prev.Model, t.Model) {
			if prev.Phase != "" && prev.Phase != "done" {
				continue
			}
			if prev.SkipBudget > 0 && maxDiffBytes > prev.SkipBudget {
				out = append(out, t)
			}
			continue
		}
		out = append(out, t)
	}
	return out
}

// PRPollerWorkflow lists open PRs and signal-with-starts the per-PR review
// workflow only for PRs whose head SHA is new.
func PRPollerWorkflow(ctx workflow.Context) (PollSummary, error) {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 10 * time.Second, BackoffCoefficient: 2, MaximumAttempts: 3,
		},
	})
	var a *Activities
	var listed ListOpenPRsResult
	if err := workflow.ExecuteActivity(actx, a.ListOpenPRs).Get(ctx, &listed); err != nil {
		return PollSummary{}, err
	}
	summary := PollSummary{Repos: listed.Repos, OpenPRs: len(listed.PRs), Targets: len(listed.Targets), Triggered: []string{}}
	labelled := map[string]bool{}
	for _, t := range listed.Targets {
		labelled[WorkflowID(t.Repo, t.PRNumber)] = true
	}
	summary.Unlabeled = len(listed.PRs) - len(labelled)
	if len(listed.Targets) > 0 {
		last := map[string]Reviewed{}
		if err := workflow.ExecuteActivity(actx, a.LastReviewedTargets, listed.Targets).Get(ctx, &last); err != nil {
			return summary, err
		}
		todo := TargetsNeedingReview(listed.Targets, last, listed.MaxDiffBytes)
		summary.Unchanged = len(listed.Targets) - len(todo)
		if len(todo) > 0 {
			var cooldowns map[string]ModelCooldown
			if err := workflow.ExecuteActivity(actx, a.UsageLimitCooldowns, listed.Targets).Get(ctx, &cooldowns); err != nil {
				return summary, err
			}
			launch, skipped := SplitTargetsByCooldown(todo, cooldowns)
			for _, s := range skipped {
				summary.SkippedUsageLimit += s.Count
				workflow.GetLogger(ctx).Info("pr-poller skip usage-limit cooldown",
					"backend", s.Backend, "model", s.Model, "cooldownRemaining", s.Remaining.String(), "skippedPRs", s.Count)
			}
			if len(launch) > 0 {
				firstBatch, restBatch := splitProbeBatch(launch)
				var firstTriggered []string
				if err := workflow.ExecuteActivity(actx, a.StartReviewTargets, firstBatch).Get(ctx, &firstTriggered); err != nil {
					return summary, err
				}
				summary.Triggered = append(summary.Triggered, firstTriggered...)
				if len(restBatch) > 0 {
					// Group remaining targets by (backend, model) in deterministic order
					// and only wait on probes whose model has remaining targets.
					restByKey := map[string][]ReviewTarget{}
					var pending []string
					for _, t := range restBatch {
						key := cooldownKey(targetBackend(t), t.Model)
						if _, seen := restByKey[key]; !seen {
							pending = append(pending, key)
						}
						restByKey[key] = append(restByKey[key], t)
					}
					probeByKey := map[string]ReviewTarget{}
					for _, t := range firstBatch {
						key := cooldownKey(targetBackend(t), t.Model)
						if _, needed := restByKey[key]; needed {
							probeByKey[key] = t
						}
					}

					// Poll probe workflows using workflow timers (holding zero
					// worker activity slots) until each probe reaches a terminal
					// state or the wait cap expires. Still-running probes are
					// treated as inconclusive and their remaining batch is
					// deferred to the next poll rather than fanned out.
					deadline := workflow.Now(ctx).Add(usageLimitProbeMaxWait)
					for len(pending) > 0 {
						if err := workflow.Sleep(ctx, usageLimitProbeInterval); err != nil {
							return summary, err
						}
						probes := make([]ReviewTarget, 0, len(pending))
						for _, key := range pending {
							probes = append(probes, probeByKey[key])
						}
						var outcomes map[string]ProbeOutcome
						if err := workflow.ExecuteActivity(actx, a.CheckProbeTargets, probes).Get(ctx, &outcomes); err != nil {
							return summary, err
						}
						var readyTargets []ReviewTarget
						var nextPending []string
						for _, key := range pending {
							outcome, ok := outcomes[key]
							if !ok || outcome.State == ProbeStateRunning {
								nextPending = append(nextPending, key)
								continue
							}
							group := restByKey[key]
							if outcome.State == ProbeStateUsageLimit {
								summary.SkippedUsageLimit += len(group)
								workflow.GetLogger(ctx).Info("pr-poller skip usage-limit cooldown",
									"backend", outcome.Backend, "model", outcome.Model,
									"cooldownRemaining", outcome.Remaining.String(), "skippedPRs", len(group))
								continue
							}
							readyTargets = append(readyTargets, group...)
						}
						if len(readyTargets) > 0 {
							var restTriggered []string
							if err := workflow.ExecuteActivity(actx, a.StartReviewTargets, readyTargets).Get(ctx, &restTriggered); err != nil {
								return summary, err
							}
							summary.Triggered = append(summary.Triggered, restTriggered...)
						}
						pending = nextPending
						if len(pending) > 0 && !workflow.Now(ctx).Before(deadline) {
							for _, key := range pending {
								group := restByKey[key]
								p := probeByKey[key]
								summary.Deferred += len(group)
								workflow.GetLogger(ctx).Info("pr-poller defer batch: probe still running",
									"backend", targetBackend(p), "model", p.Model, "deferredPRs", len(group))
							}
							break
						}
					}
				}
			}
		}
	}
	workflow.GetLogger(ctx).Info("pr-poller run",
		"repos", len(summary.Repos), "openPRs", summary.OpenPRs, "unlabeled", summary.Unlabeled, "targets", summary.Targets,
		"triggered", strings.Join(summary.Triggered, ","), "unchanged", summary.Unchanged,
		"skippedUsageLimit", summary.SkippedUsageLimit, "deferred", summary.Deferred)
	return summary, nil
}

func repoMatches(list []string, owner, fullName string) bool {
	for _, item := range list {
		item = strings.TrimSpace(item)
		if strings.EqualFold(item, fullName) || strings.EqualFold(owner+"/"+item, fullName) {
			return true
		}
	}
	return false
}

type ghRepo struct {
	FullName string `json:"full_name"`
	Archived bool   `json:"archived"`
	Disabled bool   `json:"disabled"`
	Owner    struct {
		Login string `json:"login"`
	} `json:"owner"`
}

type ghPull struct {
	Number int    `json:"number"`
	Title  string `json:"title"`
	Draft  bool   `json:"draft"`
	Head   struct {
		SHA string `json:"sha"`
	} `json:"head"`
	Labels []struct {
		Name string `json:"name"`
	} `json:"labels"`
}

// ListOpenPRs lists open PRs in the owner's non-archived repos visible to
// the configured GitHub credentials, filtered by the allow/deny lists and
// the draft setting. Installation tokens cannot call /user/repos, so App
// auth lists GET /installation/repositories instead.
func (a *Activities) ListOpenPRs(ctx context.Context) (result ListOpenPRsResult, err error) {
	scheduleID := a.Poller.ScheduleID
	if scheduleID == "" {
		scheduleID = "pr-poller"
	}
	telemetry.RecordAttemptStarted(ctx, "ListOpenPRs", telemetry.Correlation{}, attemptAttrs(ctx)...)
	ctx, run := telemetry.Start(ctx, telemetry.SpanPollerRun,
		attribute.String(telemetry.AttrPollerSchedule, scheduleID),
		attribute.String(telemetry.AttrForge, telemetry.ForgeGitHub),
	)
	defer func() {
		labelled := map[string]bool{}
		for _, t := range result.Targets {
			labelled[WorkflowID(t.Repo, t.PRNumber)] = true
		}
		run.SetAttributes(
			attribute.Int(telemetry.AttrPollerRepos, len(result.Repos)),
			attribute.Int(telemetry.AttrPollerOpenPRs, len(result.PRs)),
			attribute.Int(telemetry.AttrPollerUnlabeled, len(result.PRs)-len(labelled)),
			attribute.Int(telemetry.AttrPollerTargets, len(result.Targets)),
		)
		outcome := telemetry.OutcomeReviewed
		if err != nil {
			outcome = telemetry.OutcomeFailed
		}
		telemetry.End(run, err, "")
		telemetry.RecordAttemptFinished(ctx, "ListOpenPRs", outcome, telemetry.Classify(err, ""), telemetry.Correlation{}, attemptAttrs(ctx)...)
	}()

	gh, err := a.github()
	if err != nil {
		return ListOpenPRsResult{}, err
	}
	cfg := a.Poller
	minRemaining := cfg.MinRateRemaining
	if minRemaining <= 0 {
		minRemaining = 100
	}
	repos, err := listVisibleRepos(ctx, gh)
	if err != nil {
		return ListOpenPRsResult{}, asTemporalError(err)
	}
	result = ListOpenPRsResult{Repos: []string{}, PRs: []PRInfo{}, MaxDiffBytes: a.Review.MaxDiffBytes}
	for _, repo := range repos {
		if !strings.EqualFold(repo.Owner.Login, cfg.Owner) || repo.Archived || repo.Disabled {
			continue
		}
		if len(cfg.Repos) > 0 && !repoMatches(cfg.Repos, cfg.Owner, repo.FullName) {
			continue
		}
		if repoMatches(cfg.ExcludeRepos, cfg.Owner, repo.FullName) {
			continue
		}
		result.Repos = append(result.Repos, repo.FullName)
	}
	sort.Strings(result.Repos)
	for _, repo := range result.Repos {
		if remaining := gh.Remaining(); remaining >= 0 && remaining < minRemaining {
			activity.GetLogger(ctx).Warn("github rate limit low; stopping this poll early", "remaining", remaining)
			_, skip := telemetry.Start(ctx, telemetry.SpanScanRepo,
				attribute.String(telemetry.AttrRepo, repo),
				attribute.String(telemetry.AttrForge, telemetry.ForgeGitHub),
				attribute.String(telemetry.AttrScanSkipped, "rate_limit"),
			)
			skip.End()
			break
		}
		activity.RecordHeartbeat(ctx, repo)
		_, scan := telemetry.Start(ctx, telemetry.SpanScanRepo,
			attribute.String(telemetry.AttrRepo, repo),
			attribute.String(telemetry.AttrForge, telemetry.ForgeGitHub),
		)
		pulls, listErr := getAll[ghPull](ctx, gh, fmt.Sprintf("/repos/%s/pulls?state=open&per_page=100", repo), "list pulls")
		if listErr != nil {
			var ghErr *GitHubError
			// Any non-rate-limit 4xx (no access, empty/blocked repo...) only
			// skips that repo; it must not fail the whole poll.
			if errors.As(listErr, &ghErr) && !ghErr.RateLimited && ghErr.Status >= 400 && ghErr.Status < 500 {
				activity.GetLogger(ctx).Warn("skipping repo", "repo", repo, "error", listErr.Error())
				scan.SetAttributes(attribute.String(telemetry.AttrScanSkipped, fmt.Sprintf("http_%d", ghErr.Status)))
				scan.End()
				continue
			}
			telemetry.End(scan, listErr, "")
			return result, listErr
		}
		open, labeled := 0, 0
		for _, p := range pulls {
			if p.Draft && !cfg.IncludeDrafts {
				continue
			}
			labels := []string{}
			for _, l := range p.Labels {
				labels = append(labels, l.Name)
			}
			open++
			result.PRs = append(result.PRs, PRInfo{Repo: repo, PRNumber: p.Number, Title: p.Title, HeadSHA: p.Head.SHA, Draft: p.Draft, Labels: labels})
			if len(MatchLabels(a.Review.Labels, labels)) > 0 {
				labeled++
			}
		}
		scan.SetAttributes(
			attribute.Int(telemetry.AttrScanPRsOpen, open),
			attribute.Int(telemetry.AttrScanPRsLabeled, labeled),
		)
		scan.End()
	}
	result.Targets = TargetsForPRs(result.PRs, a.Review.Labels)
	for i := range result.Targets {
		result.Targets[i].Backend = a.Review.ReviewerBackendFor(result.Targets[i].LabelKey)
	}
	return result, nil
}

// LastReviewedTargets returns, per target workflow ID, the (head SHA, model)
// last reviewed or currently under review: first from a running or
// successfully completed workflow (failed executions do not count), then
// from the head/model markers in that label's comment. Comments without a
// model marker (pre-label reviews) do not count, so labelling a PR reviews it.
// A finished diff-budget skip also carries the budget that skipped it.
func (a *Activities) LastReviewedTargets(ctx context.Context, targets []ReviewTarget) (out map[string]Reviewed, err error) {
	c := telemetry.Correlation{}
	telemetry.RecordAttemptStarted(ctx, "LastReviewedTargets", c, attemptAttrs(ctx)...)
	defer func() {
		outcome := telemetry.OutcomeReviewed
		if err != nil {
			outcome = telemetry.OutcomeFailed
		}
		telemetry.RecordAttemptFinished(ctx, "LastReviewedTargets", outcome, telemetry.Classify(err, ""), c, attemptAttrs(ctx)...)
	}()
	out = map[string]Reviewed{}
	for _, t := range targets {
		activity.RecordHeartbeat(ctx, t.Key())
		_, span := startSpan(ctx, telemetry.SpanDedupeCheck, corrTarget(t))
		rec, recErr := a.reviewedTarget(ctx, t)
		if recErr != nil {
			telemetry.End(span, recErr, "")
			return nil, recErr
		}
		source, decision := "none", "review"
		if rec.HeadSHA != "" {
			out[t.Key()] = rec
			source = "workflow_or_comment"
			if strings.EqualFold(rec.HeadSHA, t.HeadSHA) && strings.EqualFold(rec.Model, t.Model) {
				decision = "skip"
			}
			span.SetAttributes(
				attribute.String(telemetry.AttrDedupePrevSHA, rec.HeadSHA),
				attribute.String(telemetry.AttrDedupePrevModel, rec.Model),
			)
		}
		span.SetAttributes(
			attribute.String(telemetry.AttrDedupeSource, source),
			attribute.String(telemetry.AttrDedupeDecision, decision),
		)
		span.End()
	}
	return out, nil
}

type workflowQuery int

const (
	queryNotFound workflowQuery = iota
	queryFound
	queryUnknown
)

// reviewedTarget resolves one target from its workflow query, then its comment.
// A query that fails for a reason other than not-found still uses the comment
// for the head and model, but drops the skip budget so a blip cannot retry.
func (a *Activities) reviewedTarget(ctx context.Context, t ReviewTarget) (Reviewed, error) {
	rec, q := a.reviewedFromWorkflow(ctx, t.Key())
	if q == queryFound && rec.HeadSHA != "" {
		return rec, nil
	}
	comment := Reviewed{}
	if a.Review.Sink.Type == "github" {
		gh, err := a.github()
		if err != nil {
			return Reviewed{}, err
		}
		found, err := gh.FindReviewComment(ctx, t.Repo, t.PRNumber, MarkerFor(t.LabelKey))
		if err != nil {
			var ghErr *GitHubError
			if errors.As(err, &ghErr) && !ghErr.RateLimited && (ghErr.Status == 403 || ghErr.Status == 404) {
				activity.GetLogger(ctx).Warn("skipping review comment lookup", "target", t.Key(), "error", err.Error())
				return Reviewed{}, nil
			}
			return Reviewed{}, asTemporalError(err)
		}
		if found != nil {
			comment = reviewedFromComment(found.Body)
		}
	}
	return mergeReviewRecord(rec, q, comment), nil
}

func (a *Activities) reviewedFromWorkflow(ctx context.Context, workflowID string) (Reviewed, workflowQuery) {
	if a.Temporal == nil {
		return Reviewed{}, queryNotFound
	}
	qctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	desc, err := a.Temporal.DescribeWorkflowExecution(qctx, workflowID, "")
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return Reviewed{}, queryNotFound
		}
		activity.GetLogger(ctx).Warn("workflow describe failed", "workflow", workflowID, "error", err.Error())
		return Reviewed{}, queryUnknown
	}
	info := desc.GetWorkflowExecutionInfo()
	if info == nil {
		return Reviewed{}, queryUnknown
	}
	switch info.GetStatus() {
	case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED:
	default:
		// Failed, terminated, timed out or cancelled: do not treat HeadSHA as
		// reviewed, otherwise the poller never retries until a new push.
		return Reviewed{}, queryNotFound
	}

	resp, err := a.Temporal.QueryWorkflow(qctx, workflowID, "", QueryStatus)
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return Reviewed{}, queryNotFound
		}
		if activity.IsActivity(ctx) {
			activity.GetLogger(ctx).Warn("status query failed", "workflow", workflowID, "error", err.Error())
		}
		return Reviewed{}, queryUnknown
	}
	var status Status
	if err := resp.Get(&status); err != nil {
		return Reviewed{}, queryUnknown
	}
	return reviewedFromStatus(status), queryFound
}

// reviewedFromStatus copies the workflow query. SkipBudget is set only when
// the cycle finished and its result is for this same head and model, so an
// in-flight review is not restarted and a newer head does not inherit an
// older skip.
func reviewedFromStatus(status Status) Reviewed {
	head, model := status.HeadSHA, status.Model
	if head == "" && status.LastResult != nil {
		head = status.LastResult.HeadSHA
		if model == "" {
			model = status.LastResult.Model
		}
	}
	if head == "" {
		return Reviewed{}
	}
	rec := Reviewed{HeadSHA: head, Model: model, Phase: status.Phase}
	if status.Phase != "done" || status.LastResult == nil {
		return rec
	}
	result := status.LastResult
	if !strings.EqualFold(result.HeadSHA, head) {
		return rec
	}
	if result.Model != "" && !strings.EqualFold(result.Model, model) {
		return rec
	}
	rec.SkipBudget = budgetSkipLimit(result.Skipped)
	return rec
}

func reviewedFromComment(body string) Reviewed {
	sha, model := HeadSHAFromComment(body), ModelFromComment(body)
	if sha == "" || model == "" {
		return Reviewed{}
	}
	return Reviewed{HeadSHA: sha, Model: model, SkipBudget: budgetSkipLimit(body)}
}

func mergeReviewRecord(fromWorkflow Reviewed, q workflowQuery, comment Reviewed) Reviewed {
	if q == queryFound && fromWorkflow.HeadSHA != "" {
		return fromWorkflow
	}
	if q == queryUnknown {
		comment.SkipBudget = 0
		comment.Phase = ""
	}
	if fromWorkflow.HeadSHA != "" {
		return fromWorkflow
	}
	return comment
}

// StartReviewTargets signal-with-starts one review workflow per target
// (same request shape as the webhook) with a GitHub API diffUrl.
func (a *Activities) StartReviewTargets(ctx context.Context, targets []ReviewTarget) (started []string, err error) {
	telemetry.RecordAttemptStarted(ctx, "StartReviewTargets", telemetry.Correlation{}, attemptAttrs(ctx)...)
	defer func() {
		outcome := telemetry.OutcomeReviewed
		if err != nil {
			outcome = telemetry.OutcomeFailed
		}
		telemetry.RecordAttemptFinished(ctx, "StartReviewTargets", outcome, telemetry.Classify(err, ""), telemetry.Correlation{},
			append(attemptAttrs(ctx), attribute.Int(telemetry.AttrPollerTriggered, len(started)))...)
	}()
	if a.Temporal == nil {
		return nil, temporal.NewNonRetryableApplicationError("StartReviewTargets needs a Temporal client", "NoTemporalClient", nil)
	}
	started = []string{}
	for _, t := range targets {
		tc := corrTarget(t)
		sctx, span := startSpan(ctx, telemetry.SpanStartTarget, tc)
		request := reviewRequestForTarget(a.apiBase(), t)
		request.ApproveOnClean = a.Review.EffectiveApproveOnClean(t.LabelKey)
		request.Forge = telemetry.ForgeGitHub
		request.TraceLink = telemetry.TraceParent(sctx)
		telemetry.RecordCycleStarted(sctx, tc, request.TraceLink)
		// Fresh trace for the review workflow: link, don't parent, under the poller.
		startErr := StartReview(telemetry.WithoutSpan(sctx), a.Temporal, a.TaskQueue, t.Key(), request)
		if startErr != nil {
			telemetry.End(span, startErr, "")
			return started, startErr
		}
		span.End()
		started = append(started, fmt.Sprintf("%s#%d:%s@%.7s(%s)", t.Repo, t.PRNumber, t.LabelKey, t.HeadSHA, t.Model))
	}
	return started, nil
}

// StartReview signal-with-starts a review workflow; a running execution gets
// the request as a new-push signal instead of a duplicate run.
func StartReview(ctx context.Context, c TemporalClient, taskQueue, workflowID string, request ReviewRequest) error {
	_, err := c.SignalWithStartWorkflow(ctx, workflowID, SignalNewPush, request,
		client.StartWorkflowOptions{
			ID:                    workflowID,
			TaskQueue:             taskQueue,
			WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		},
		CodeReviewWorkflow, request)
	return err
}

// EnsurePollerSchedule creates the poller schedule, or updates it to match
// config if it already exists (idempotent across restarts).
func EnsurePollerSchedule(ctx context.Context, c client.Client, cfg PollerConfig, taskQueue string) error {
	interval, err := cfg.IntervalDuration()
	if err != nil {
		return err
	}
	spec := client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: interval}}}
	action := &client.ScheduleWorkflowAction{
		ID:        cfg.ScheduleID + "-run",
		Workflow:  PRPollerWorkflow,
		TaskQueue: taskQueue,
	}
	_, err = c.ScheduleClient().Create(ctx, client.ScheduleOptions{
		ID:      cfg.ScheduleID,
		Spec:    spec,
		Action:  action,
		Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
	})
	if err == nil {
		return nil
	}
	if !errors.Is(err, temporal.ErrScheduleAlreadyRunning) {
		return err
	}
	handle := c.ScheduleClient().GetHandle(ctx, cfg.ScheduleID)
	return handle.Update(ctx, client.ScheduleUpdateOptions{
		DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			s := in.Description.Schedule
			s.Spec = &spec
			s.Action = action
			if s.Policy == nil {
				s.Policy = &client.SchedulePolicies{}
			}
			s.Policy.Overlap = enums.SCHEDULE_OVERLAP_POLICY_SKIP
			return &client.ScheduleUpdate{Schedule: &s}, nil
		},
	})
}
