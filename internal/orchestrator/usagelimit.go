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
)

// usageLimitProbeTimeout is how long PRPollerWorkflow sleeps in a workflow
// timer after launching the first review of a model before checking whether
// it failed fast with ReviewerUsageLimit and fanning out the rest of that
// model's batch.
var usageLimitProbeTimeout = 30 * time.Second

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

func targetBackend(ReviewTarget) string { return reviewerBackendCursor }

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
		model, backend, failedAt, hit := a.usageLimitFailure(ctx, workflowID, runID)
		if !hit {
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

func (a *Activities) usageLimitFailure(ctx context.Context, workflowID, runID string) (model, backend string, failedAt time.Time, hit bool) {
	backend = reviewerBackendCursor
	model = modelFromWorkflowID(workflowID, a.Review.Labels)
	// Fetch only the close event so PR diffs stored in earlier history events
	// are never downloaded into the orchestrator pod.
	iter := a.Temporal.GetWorkflowHistory(ctx, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			activityWarn(ctx, "reading workflow history failed", "workflow", workflowID, "error", err.Error())
			return model, backend, failedAt, false
		}
		if failed := event.GetWorkflowExecutionFailedEventAttributes(); failed != nil {
			if event.GetEventTime() != nil {
				failedAt = event.GetEventTime().AsTime()
			}
			var detailModel string
			hit, detailModel = failureUsageLimit(failed.GetFailure())
			if detailModel != "" {
				model = detailModel
			}
		}
	}
	if model == "" {
		model = "unknown"
	}
	return model, backend, failedAt, hit
}

func failureUsageLimit(f *failure.Failure) (hit bool, model string) {
	fromReviewActivity := false
	textHit := false
	for f != nil {
		if act := f.GetActivityFailureInfo(); act != nil && act.GetActivityType().GetName() == "RunReviewAgent" {
			fromReviewActivity = true
		}
		if app := f.GetApplicationFailureInfo(); app != nil && app.GetType() == ReviewerUsageLimitError {
			if details := app.GetDetails(); details != nil && len(details.GetPayloads()) > 0 {
				var m string
				if err := converter.GetDefaultDataConverter().FromPayloads(details, &m); err == nil && strings.TrimSpace(m) != "" {
					model = strings.TrimSpace(m)
				}
			}
			return true, model
		}
		if blob := f.GetMessage(); blob != "" && telemetry.Classify(errors.New(blob), "") == telemetry.ClassUsageLimit {
			textHit = true
		}
		f = f.GetCause()
	}
	// Only accept text-based classification for failures from RunReviewAgent so
	// GitHub API rate-limit errors in FetchDiff/PostReview never trip LLM cooldowns.
	return fromReviewActivity && textHit, ""
}

func modelFromWorkflowID(workflowID string, rules []LabelRule) string {
	// review:<repo>#<n>:<key>
	i := strings.LastIndex(workflowID, ":")
	if i < 0 || i+1 >= len(workflowID) {
		return ""
	}
	key := workflowID[i+1:]
	for _, r := range rules {
		if r.Key == key {
			return r.Model
		}
	}
	return ""
}
