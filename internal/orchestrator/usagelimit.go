package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"

	"agent-gateway/internal/telemetry"
)

const (
	// DefaultUsageLimitCooldown is how long pr-poller refuses to launch new
	// reviews for a model/backend after a ReviewerUsageLimit failure.
	DefaultUsageLimitCooldown = time.Hour
	reviewerBackendCursor     = telemetry.ProviderCursor

	ProbeStateRunning    = "running"
	ProbeStateReady      = "ready"
	ProbeStateUsageLimit = "usage_limit"
)

// usageLimitProbeInterval and usageLimitProbeMaxWait bound PRPollerWorkflow's
// workflow-timer polling loop after launching the first review per model.
// Probes that are still running at the cap are treated as inconclusive (their
// remaining batch is deferred to the next poll rather than fanned out).
var (
	usageLimitProbeInterval = 15 * time.Second
	usageLimitProbeMaxWait  = 5 * time.Minute
)

// ProbeOutcome reports the observed state of one per-model probe workflow.
type ProbeOutcome struct {
	Backend   string        `json:"backend"`
	Model     string        `json:"model"`
	State     string        `json:"state"`
	Remaining time.Duration `json:"remaining,omitempty"`
}

// ModelCooldown is an active usage-limit circuit breaker for one backend/model.
type ModelCooldown struct {
	Backend   string        `json:"backend"`
	Model     string        `json:"model"`
	FailedAt  time.Time     `json:"failedAt"`
	Until     time.Time     `json:"until"`
	Remaining time.Duration `json:"remaining"`
}

// CooldownSkip is one model/backend group skipped by the poller.
type CooldownSkip struct {
	Backend   string        `json:"backend"`
	Model     string        `json:"model"`
	Remaining time.Duration `json:"remaining"`
	Count     int           `json:"count"`
}

func heartbeat(ctx context.Context, detail string) {
	if activity.IsActivity(ctx) {
		activity.RecordHeartbeat(ctx, detail)
	}
}

func activityWarn(ctx context.Context, msg string, keysAndValues ...interface{}) {
	if activity.IsActivity(ctx) {
		activity.GetLogger(ctx).Warn(msg, keysAndValues...)
		return
	}
	log.Printf("[orchestrator] %s %v", msg, keysAndValues)
}

func activityInfo(ctx context.Context, msg string, keysAndValues ...interface{}) {
	if activity.IsActivity(ctx) {
		activity.GetLogger(ctx).Info(msg, keysAndValues...)
		return
	}
	log.Printf("[orchestrator] %s %v", msg, keysAndValues)
}

func cooldownKey(backend, model string) string {
	if backend == "" {
		backend = reviewerBackendCursor
	}
	return strings.ToLower(backend) + "/" + strings.ToLower(strings.TrimSpace(model))
}

func targetBackend(t ReviewTarget) string {
	if b := strings.ToLower(strings.TrimSpace(t.Backend)); b != "" {
		return b
	}
	return reviewerBackendCursor
}

// splitProbeBatch splits targets into one probe target per (backend, model)
// group and the remaining targets in each group, preserving deterministic order.
func splitProbeBatch(targets []ReviewTarget) (first, rest []ReviewTarget) {
	seen := map[string]bool{}
	for _, t := range targets {
		key := cooldownKey(targetBackend(t), t.Model)
		if !seen[key] {
			seen[key] = true
			first = append(first, t)
		} else {
			rest = append(rest, t)
		}
	}
	return first, rest
}

// SplitTargetsByCooldown partitions targets into those that may launch and
// those whose model/backend is still inside a usage-limit cooldown.
func SplitTargetsByCooldown(targets []ReviewTarget, cooldowns map[string]ModelCooldown) (launch []ReviewTarget, skipped []CooldownSkip) {
	if len(cooldowns) == 0 {
		return targets, nil
	}
	skippedAt := map[string]int{}
	for _, t := range targets {
		key := cooldownKey(targetBackend(t), t.Model)
		cd, blocked := cooldowns[key]
		if !blocked {
			launch = append(launch, t)
			continue
		}
		if _, seen := skippedAt[key]; !seen {
			skipped = append(skipped, CooldownSkip{Backend: cd.Backend, Model: cd.Model, Remaining: cd.Remaining})
			skippedAt[key] = len(skipped) - 1
		}
		skipped[skippedAt[key]].Count++
	}
	return launch, skipped
}

func (p PollerConfig) UsageLimitCooldownDuration() (time.Duration, error) {
	raw := strings.TrimSpace(p.UsageLimitCooldown)
	if raw == "" {
		return DefaultUsageLimitCooldown, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("poller.usageLimitCooldown must be a positive Go duration, got %q", p.UsageLimitCooldown)
	}
	return d, nil
}

// UsageLimitCooldowns reports model/backend keys currently inside the
// usage-limit cooldown, using Temporal workflow close events so the breaker
// survives pod restarts and OOMKills without downloading full diff histories.
// Cursor CLI has no cheap non-spawning quota check, so recent
// ReviewerUsageLimit failures are the source of truth.
func (a *Activities) UsageLimitCooldowns(ctx context.Context, targets []ReviewTarget) (out map[string]ModelCooldown, err error) {
	telemetry.RecordAttemptStarted(ctx, "UsageLimitCooldowns", telemetry.Correlation{}, attemptAttrs(ctx)...)
	defer func() {
		outcome := telemetry.OutcomeReviewed
		if err != nil {
			outcome = telemetry.OutcomeFailed
		}
		telemetry.RecordAttemptFinished(ctx, "UsageLimitCooldowns", outcome, telemetry.Classify(err, ""), telemetry.Correlation{}, attemptAttrs(ctx)...)
	}()
	out = map[string]ModelCooldown{}
	if a.Temporal == nil {
		return out, nil
	}
	cooldown, cerr := a.Poller.UsageLimitCooldownDuration()
	if cerr != nil {
		return nil, cerr
	}
	now := time.Now()
	since := now.Add(-cooldown)
	seen := map[string]struct{}{}
	consider := func(workflowID, runID string, closeTime time.Time) {
		if workflowID == "" {
			return
		}
		id := workflowID + "/" + runID
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		if !closeTime.IsZero() && now.Sub(closeTime) > cooldown {
			return
		}
		model, backend, failedAt, hit, uerr := a.usageLimitFailure(ctx, workflowID, runID)
		if uerr != nil || !hit {
			return
		}
		if failedAt.IsZero() {
			failedAt = closeTime
		}
		if failedAt.IsZero() {
			failedAt = now
		}
		if now.Sub(failedAt) > cooldown {
			return
		}
		key := cooldownKey(backend, model)
		until := failedAt.Add(cooldown)
		remaining := until.Sub(now)
		if remaining <= 0 {
			return
		}
		prev, exists := out[key]
		if exists && prev.Until.After(until) {
			return
		}
		out[key] = ModelCooldown{Backend: backend, Model: model, FailedAt: failedAt, Until: until, Remaining: remaining}
	}

	if listErr := a.forEachFailedReview(ctx, since, func(info *workflow.WorkflowExecutionInfo) {
		closeTime := time.Time{}
		if ts := info.GetCloseTime(); ts != nil {
			closeTime = ts.AsTime()
		}
		exec := info.GetExecution()
		runID := ""
		workflowID := ""
		if exec != nil {
			workflowID, runID = exec.GetWorkflowId(), exec.GetRunId()
		}
		consider(workflowID, runID, closeTime)
	}); listErr != nil {
		activityWarn(ctx, "listing failed review workflows for usage-limit cooldown failed; falling back to current targets", "error", listErr.Error())
	}

	// Also inspect the current targets directly via mutable state to cover
	// visibility indexing lag right after a fast failure (or if ListWorkflow failed).
	for _, t := range targets {
		heartbeat(ctx, t.Key())
		desc, derr := a.Temporal.DescribeWorkflowExecution(ctx, t.Key(), "")
		if derr != nil {
			var notFound *serviceerror.NotFound
			if errors.As(derr, &notFound) {
				continue
			}
			activityWarn(ctx, "workflow describe failed during usage-limit check", "workflow", t.Key(), "error", derr.Error())
			continue
		}
		info := desc.GetWorkflowExecutionInfo()
		if info == nil || info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_FAILED {
			continue
		}
		closeTime := time.Time{}
		if ts := info.GetCloseTime(); ts != nil {
			closeTime = ts.AsTime()
		}
		runID := ""
		if exec := info.GetExecution(); exec != nil {
			runID = exec.GetRunId()
		}
		consider(t.Key(), runID, closeTime)
	}

	for _, cd := range out {
		activityInfo(ctx, "usage-limit cooldown active",
			"backend", cd.Backend, "model", cd.Model, "cooldownRemaining", cd.Remaining.String(), "failedAt", cd.FailedAt.UTC().Format(time.RFC3339))
	}
	return out, nil
}

func (a *Activities) forEachFailedReview(ctx context.Context, since time.Time, fn func(*workflow.WorkflowExecutionInfo)) error {
	query := fmt.Sprintf(`WorkflowType = "CodeReviewWorkflow" AND ExecutionStatus = "Failed" AND CloseTime >= "%s"`, since.UTC().Format(time.RFC3339))
	var token []byte
	for {
		resp, err := a.Temporal.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			PageSize:      100,
			NextPageToken: token,
			Query:         query,
		})
		if err != nil {
			return err
		}
		for _, info := range resp.GetExecutions() {
			fn(info)
		}
		token = resp.GetNextPageToken()
		if len(token) == 0 {
			return nil
		}
	}
}

func (a *Activities) usageLimitFailure(ctx context.Context, workflowID, runID string) (model, backend string, failedAt time.Time, hit bool, err error) {
	labelKey := labelKeyFromWorkflowID(workflowID)
	backend = a.Review.ReviewerBackendFor(labelKey)
	model = modelFromWorkflowID(workflowID, a.Review.Labels)
	// Fetch only the close event so PR diffs stored in earlier history events
	// are never downloaded into the orchestrator pod.
	iter := a.Temporal.GetWorkflowHistory(ctx, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	for iter.HasNext() {
		event, nextErr := iter.Next()
		if nextErr != nil {
			activityWarn(ctx, "reading workflow history failed", "workflow", workflowID, "error", nextErr.Error())
			return model, backend, failedAt, false, nextErr
		}
		if failed := event.GetWorkflowExecutionFailedEventAttributes(); failed != nil {
			if event.GetEventTime() != nil {
				failedAt = event.GetEventTime().AsTime()
			}
			var detailModel, detailBackend string
			hit, detailModel, detailBackend = failureUsageLimit(failed.GetFailure())
			if detailModel != "" {
				model = detailModel
			}
			if detailBackend != "" {
				backend = detailBackend
			}
		}
	}
	if model == "" {
		model = "unknown"
	}
	return model, backend, failedAt, hit, nil
}

// CheckProbeTargets inspects the current execution status of each per-model
// probe workflow started by PRPollerWorkflow. Running or unreadable workflows
// stay ProbeStateRunning (fail-closed) so the poller never fans out a batch
// while the probe could still hit a usage limit.
func (a *Activities) CheckProbeTargets(ctx context.Context, targets []ReviewTarget) (out map[string]ProbeOutcome, err error) {
	telemetry.RecordAttemptStarted(ctx, "CheckProbeTargets", telemetry.Correlation{}, attemptAttrs(ctx)...)
	defer func() {
		outcome := telemetry.OutcomeReviewed
		if err != nil {
			outcome = telemetry.OutcomeFailed
		}
		telemetry.RecordAttemptFinished(ctx, "CheckProbeTargets", outcome, telemetry.Classify(err, ""), telemetry.Correlation{}, attemptAttrs(ctx)...)
	}()
	out = map[string]ProbeOutcome{}
	cooldown, cerr := a.Poller.UsageLimitCooldownDuration()
	if cerr != nil {
		cooldown = DefaultUsageLimitCooldown
	}
	now := time.Now()
	for _, t := range targets {
		heartbeat(ctx, "probe:"+t.Key())
		backend := targetBackend(t)
		key := cooldownKey(backend, t.Model)
		if a.Temporal == nil {
			out[key] = ProbeOutcome{Backend: backend, Model: t.Model, State: ProbeStateReady}
			continue
		}
		outcome := ProbeOutcome{Backend: backend, Model: t.Model, State: ProbeStateRunning}
		desc, derr := a.Temporal.DescribeWorkflowExecution(ctx, t.Key(), "")
		if derr != nil {
			activityWarn(ctx, "probe workflow describe failed; treating probe as running", "workflow", t.Key(), "error", derr.Error())
			out[key] = outcome
			continue
		}
		info := desc.GetWorkflowExecutionInfo()
		if info == nil {
			out[key] = outcome
			continue
		}
		switch info.GetStatus() {
		case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
			out[key] = outcome
		case enums.WORKFLOW_EXECUTION_STATUS_FAILED:
			runID := ""
			if exec := info.GetExecution(); exec != nil {
				runID = exec.GetRunId()
			}
			_, _, failedAt, hit, herr := a.usageLimitFailure(ctx, t.Key(), runID)
			if herr != nil {
				out[key] = outcome
				continue
			}
			if hit {
				remaining := cooldown
				if !failedAt.IsZero() {
					if r := failedAt.Add(cooldown).Sub(now); r > 0 {
						remaining = r
					}
				}
				outcome.State = ProbeStateUsageLimit
				outcome.Remaining = remaining
			} else {
				outcome.State = ProbeStateReady
			}
			out[key] = outcome
		default:
			outcome.State = ProbeStateReady
			out[key] = outcome
		}
	}
	return out, nil
}

func failureUsageLimit(f *failure.Failure) (hit bool, model, backend string) {
	fromReviewActivity := false
	textHit := false
	for f != nil {
		if act := f.GetActivityFailureInfo(); act != nil && act.GetActivityType().GetName() == "RunReviewAgent" {
			fromReviewActivity = true
		}
		if app := f.GetApplicationFailureInfo(); app != nil && app.GetType() == ReviewerUsageLimitError {
			if details := app.GetDetails(); details != nil {
				n := len(details.GetPayloads())
				var m, b string
				if n >= 2 {
					if err := converter.GetDefaultDataConverter().FromPayloads(details, &m, &b); err == nil {
						model = strings.TrimSpace(m)
						backend = strings.ToLower(strings.TrimSpace(b))
					}
				} else if n == 1 {
					if err := converter.GetDefaultDataConverter().FromPayloads(details, &m); err == nil {
						model = strings.TrimSpace(m)
					}
				}
			}
			return true, model, backend
		}
		if blob := f.GetMessage(); blob != "" && telemetry.Classify(errors.New(blob), "") == telemetry.ClassUsageLimit {
			textHit = true
		}
		f = f.GetCause()
	}
	// Only accept text-based classification for failures from RunReviewAgent so
	// GitHub API rate-limit errors in FetchDiff/PostReview never trip LLM cooldowns.
	return fromReviewActivity && textHit, "", ""
}

func labelKeyFromWorkflowID(workflowID string) string {
	// review:<repo>#<n>:<key>
	i := strings.LastIndex(workflowID, ":")
	if i < 0 || i+1 >= len(workflowID) {
		return ""
	}
	return workflowID[i+1:]
}

func modelFromWorkflowID(workflowID string, rules []LabelRule) string {
	key := labelKeyFromWorkflowID(workflowID)
	if key == "" {
		return ""
	}
	for _, r := range rules {
		if r.Key == key {
			return r.Model
		}
	}
	return ""
}
