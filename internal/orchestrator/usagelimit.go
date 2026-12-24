package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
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
	usageLimitProbeEvery      = 500 * time.Millisecond
	reviewerBackendCursor     = telemetry.ProviderCursor
)

// usageLimitProbeTimeout is how long StartReviewTargets waits on the first
// launched review of a model to see a fast usage-limit failure before
// fanning out the rest of that model's batch. Tests may shorten it.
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
// usage-limit cooldown, using Temporal workflow failure history so the
// breaker survives pod restarts and OOMKills. Cursor CLI has no cheap
// non-spawning quota check, so recent ReviewerUsageLimit failures are the
// source of truth.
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

	if listErr := a.forEachFailedReview(ctx, func(info *workflow.WorkflowExecutionInfo) {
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

func (a *Activities) forEachFailedReview(ctx context.Context, fn func(*workflow.WorkflowExecutionInfo)) error {
	var token []byte
	for {
		resp, err := a.Temporal.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			PageSize:      100,
			NextPageToken: token,
			Query:         `WorkflowType = "CodeReviewWorkflow" AND ExecutionStatus = "Failed"`,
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
	iter := a.Temporal.GetWorkflowHistory(ctx, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			activityWarn(ctx, "reading workflow history failed", "workflow", workflowID, "error", err.Error())
			return model, backend, failedAt, false
		}
		if started := event.GetWorkflowExecutionStartedEventAttributes(); started != nil && started.GetInput() != nil {
			var req ReviewRequest
			if err := converter.GetDefaultDataConverter().FromPayloads(started.GetInput(), &req); err == nil {
				if req.Model != "" {
					model = req.Model
				}
			}
		}
		if failed := event.GetWorkflowExecutionFailedEventAttributes(); failed != nil {
			if event.GetEventTime() != nil {
				failedAt = event.GetEventTime().AsTime()
			}
			hit = failureIsUsageLimit(failed.GetFailure())
		}
	}
	if model == "" {
		model = "unknown"
	}
	return model, backend, failedAt, hit
}

func failureIsUsageLimit(f *failure.Failure) bool {
	for f != nil {
		if app := f.GetApplicationFailureInfo(); app != nil && app.GetType() == ReviewerUsageLimitError {
			return true
		}
		blob := f.GetMessage()
		if telemetry.Classify(errors.New(blob), "") == telemetry.ClassUsageLimit {
			return true
		}
		f = f.GetCause()
	}
	return false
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

func (a *Activities) activeCooldowns(ctx context.Context, targets []ReviewTarget) map[string]ModelCooldown {
	cooldowns, err := a.UsageLimitCooldowns(ctx, targets)
	if err != nil {
		activityWarn(ctx, "usage-limit cooldown check failed; launching reviews", "error", err.Error())
		return map[string]ModelCooldown{}
	}
	return cooldowns
}

func logCooldownSkips(ctx context.Context, skipped []CooldownSkip) {
	for _, s := range skipped {
		activityInfo(ctx, "skipping PR reviews: usage-limit cooldown",
			"backend", s.Backend, "model", s.Model, "cooldownRemaining", s.Remaining.String(), "skippedPRs", s.Count)
		_, span := telemetry.Start(ctx, "agentflow.poller.usage_limit_skip",
			attribute.String(telemetry.AttrGenAIModel, s.Model),
			attribute.String("agentflow.reviewer.backend", s.Backend),
			attribute.String("agentflow.usage_limit.cooldown_remaining", s.Remaining.String()),
			attribute.Int("agentflow.poller.skipped_usage_limit", s.Count),
		)
		span.End()
	}
}

// probeUsageLimit waits briefly for a just-started review to fail with
// ReviewerUsageLimit. Usage-limit failures return in a few seconds; a real
// review stays running, and the probe then lets the rest of the batch launch.
func (a *Activities) probeUsageLimit(ctx context.Context, t ReviewTarget) bool {
	if a.Temporal == nil {
		return false
	}
	deadline := time.Now().Add(usageLimitProbeTimeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return false
		}
		heartbeat(ctx, "probe:"+t.Key())
		desc, err := a.Temporal.DescribeWorkflowExecution(ctx, t.Key(), "")
		if err != nil {
			time.Sleep(usageLimitProbeEvery)
			continue
		}
		info := desc.GetWorkflowExecutionInfo()
		if info == nil {
			time.Sleep(usageLimitProbeEvery)
			continue
		}
		switch info.GetStatus() {
		case enums.WORKFLOW_EXECUTION_STATUS_RUNNING, enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW:
			time.Sleep(usageLimitProbeEvery)
			continue
		case enums.WORKFLOW_EXECUTION_STATUS_FAILED:
			runID := ""
			if exec := info.GetExecution(); exec != nil {
				runID = exec.GetRunId()
			}
			_, _, _, hit := a.usageLimitFailure(ctx, t.Key(), runID)
			return hit
		default:
			return false
		}
	}
	return false
}
