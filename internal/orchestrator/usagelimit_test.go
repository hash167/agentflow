package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSplitTargetsByCooldownScopesByModel(t *testing.T) {
	opus := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 1, HeadSHA: "aaa"}, LabelKey: "claude", Model: "claude-opus-5-5-high"}
	opus2 := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb"}, LabelKey: "claude", Model: "claude-opus-5-5-high"}
	grok := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 1, HeadSHA: "aaa"}, LabelKey: "default", Model: "grok-4.7"}
	cooldowns := map[string]ModelCooldown{
		cooldownKey(reviewerBackendCursor, opus.Model): {
			Backend: reviewerBackendCursor, Model: opus.Model, Remaining: 45 * time.Minute,
		},
	}
	launch, skipped := SplitTargetsByCooldown([]ReviewTarget{opus, grok, opus2}, cooldowns)
	require.Equal(t, []ReviewTarget{grok}, launch)
	require.Len(t, skipped, 1)
	require.Equal(t, opus.Model, skipped[0].Model)
	require.Equal(t, 2, skipped[0].Count)
	require.Equal(t, 45*time.Minute, skipped[0].Remaining)
}

func TestPRPollerSkipsUsageLimitCooldownAndKeepsOtherModels(t *testing.T) {
	prs := []PRInfo{
		{Repo: "o/b", PRNumber: 2, HeadSHA: "bbb", Labels: []string{LabelDefault, LabelClaude}},
		{Repo: "o/b", PRNumber: 3, HeadSHA: "ccc", Labels: []string{LabelClaude}},
	}
	listed := ListOpenPRsResult{Repos: []string{"o/b"}, PRs: prs, Targets: TargetsForPRs(prs, testRules), MaxDiffBytes: 500_000}
	require.Len(t, listed.Targets, 3)

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{}
	env.RegisterActivity(a)
	env.OnActivity(a.ListOpenPRs, mock.Anything).Return(listed, nil).Once()
	env.OnActivity(a.LastReviewedTargets, mock.Anything, listed.Targets).Return(map[string]Reviewed{}, nil).Once()
	env.OnActivity(a.UsageLimitCooldowns, mock.Anything, listed.Targets).Return(map[string]ModelCooldown{
		cooldownKey(reviewerBackendCursor, "claude-opus-5-5-high"): {
			Backend: reviewerBackendCursor, Model: "claude-opus-5-5-high", Remaining: 50 * time.Minute,
		},
	}, nil).Once()
	env.OnActivity(a.StartReviewTargets, mock.Anything, []ReviewTarget{listed.Targets[0]}).Return([]string{listed.Targets[0].Key()}, nil).Once()
	env.ExecuteWorkflow(PRPollerWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var summary PollSummary
	require.NoError(t, env.GetWorkflowResult(&summary))
	require.Equal(t, []string{listed.Targets[0].Key()}, summary.Triggered)
	require.Equal(t, 2, summary.SkippedUsageLimit)
	env.AssertExpectations(t)
}

func TestPRPollerResumesAfterUsageLimitCooldownExpires(t *testing.T) {
	pr := PRInfo{Repo: "o/a", PRNumber: 10, HeadSHA: "abc", Labels: []string{LabelClaude}}
	listed := ListOpenPRsResult{Repos: []string{pr.Repo}, PRs: []PRInfo{pr}, Targets: TargetsForPRs([]PRInfo{pr}, testRules), MaxDiffBytes: 500_000}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{}
	env.RegisterActivity(a)
	env.OnActivity(a.ListOpenPRs, mock.Anything).Return(listed, nil).Once()
	env.OnActivity(a.LastReviewedTargets, mock.Anything, listed.Targets).Return(map[string]Reviewed{}, nil).Once()
	env.OnActivity(a.UsageLimitCooldowns, mock.Anything, listed.Targets).Return(map[string]ModelCooldown{}, nil).Once()
	env.OnActivity(a.StartReviewTargets, mock.Anything, listed.Targets).Return([]string{listed.Targets[0].Key()}, nil).Once()
	env.ExecuteWorkflow(PRPollerWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var summary PollSummary
	require.NoError(t, env.GetWorkflowResult(&summary))
	require.Equal(t, []string{listed.Targets[0].Key()}, summary.Triggered)
	require.Equal(t, 0, summary.SkippedUsageLimit)
	env.AssertExpectations(t)
}

type fakeHistoryIter struct {
	events []*history.HistoryEvent
	i      int
}

func (f *fakeHistoryIter) HasNext() bool { return f.i < len(f.events) }
func (f *fakeHistoryIter) Next() (*history.HistoryEvent, error) {
	e := f.events[f.i]
	f.i++
	return e, nil
}

type fakeTemporal struct {
	failed     []*workflow.WorkflowExecutionInfo
	hist       map[string][]*history.HistoryEvent
	desc       map[string]*workflowservice.DescribeWorkflowExecutionResponse
	descErr    map[string]error
	lastQuery  string
	lastFilter enums.HistoryEventFilterType
}

func (f *fakeTemporal) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if f.descErr != nil {
		if err, ok := f.descErr[workflowID]; ok {
			return nil, err
		}
	}
	if f.desc != nil {
		if d, ok := f.desc[workflowID]; ok {
			return d, nil
		}
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{}, nil
}
func (f *fakeTemporal) QueryWorkflow(context.Context, string, string, string, ...interface{}) (converter.EncodedValue, error) {
	return nil, nil
}
func (f *fakeTemporal) SignalWithStartWorkflow(context.Context, string, string, interface{}, client.StartWorkflowOptions, interface{}, ...interface{}) (client.WorkflowRun, error) {
	return nil, nil
}
func (f *fakeTemporal) GetWorkflowHistory(_ context.Context, workflowID, _ string, _ bool, filterType enums.HistoryEventFilterType) client.HistoryEventIterator {
	f.lastFilter = filterType
	return &fakeHistoryIter{events: f.hist[workflowID]}
}
func (f *fakeTemporal) ListWorkflow(_ context.Context, req *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	f.lastQuery = req.GetQuery()
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: f.failed}, nil
}

func usageLimitHistory(t *testing.T, model string, failedAt time.Time) []*history.HistoryEvent {
	t.Helper()
	details, err := converter.GetDefaultDataConverter().ToPayloads(model)
	require.NoError(t, err)
	return []*history.HistoryEvent{
		{
			EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
			EventTime: timestamppb.New(failedAt),
			Attributes: &history.HistoryEvent_WorkflowExecutionFailedEventAttributes{
				WorkflowExecutionFailedEventAttributes: &history.WorkflowExecutionFailedEventAttributes{
					Failure: &failure.Failure{
						Message: "activity error",
						FailureInfo: &failure.Failure_ActivityFailureInfo{
							ActivityFailureInfo: &failure.ActivityFailureInfo{
								ActivityType: &common.ActivityType{Name: "RunReviewAgent"},
							},
						},
						Cause: &failure.Failure{
							Message: "reviewer usage limit",
							FailureInfo: &failure.Failure_ApplicationFailureInfo{
								ApplicationFailureInfo: &failure.ApplicationFailureInfo{
									Type:         ReviewerUsageLimitError,
									NonRetryable: true,
									Details:      details,
								},
							},
						},
					},
				},
			},
		},
	}
}

func TestUsageLimitCooldownsReadsCloseEventWithCloseTimeFilter(t *testing.T) {
	now := time.Now()
	wfID := ReviewWorkflowID("o/a", 1, "claude")
	ft := &fakeTemporal{
		failed: []*workflow.WorkflowExecutionInfo{{
			Execution: &common.WorkflowExecution{WorkflowId: wfID, RunId: "run-1"},
			Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			CloseTime: timestamppb.New(now.Add(-10 * time.Minute)),
		}},
		hist: map[string][]*history.HistoryEvent{
			// Model in error details overrides label rule model when config changed.
			wfID: usageLimitHistory(t, "claude-opus-5-5-high", now.Add(-10*time.Minute)),
		},
	}
	a := &Activities{
		Temporal: ft,
		Poller:   PollerConfig{UsageLimitCooldown: "1h"},
		Review:   ReviewConfig{Labels: testRules},
	}
	got, err := a.UsageLimitCooldowns(context.Background(), nil)
	require.NoError(t, err)
	require.Contains(t, ft.lastQuery, `CloseTime >= "`, "ListWorkflow must bound scan by CloseTime")
	require.Equal(t, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT, ft.lastFilter, "must fetch only close event, not full diff history")

	cd, ok := got[cooldownKey(reviewerBackendCursor, "claude-opus-5-5-high")]
	require.True(t, ok, "%v", got)
	require.Equal(t, "claude-opus-5-5-high", cd.Model)
	require.Greater(t, cd.Remaining, 40*time.Minute)

	_, grokBlocked := got[cooldownKey(reviewerBackendCursor, "grok-4.7")]
	require.False(t, grokBlocked)
}

func TestUsageLimitCooldownsIgnoresNonReviewerRateLimitErrors(t *testing.T) {
	now := time.Now()
	wfID := ReviewWorkflowID("o/a", 1, "claude")
	ft := &fakeTemporal{
		failed: []*workflow.WorkflowExecutionInfo{{
			Execution: &common.WorkflowExecution{WorkflowId: wfID, RunId: "run-1"},
			Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			CloseTime: timestamppb.New(now.Add(-5 * time.Minute)),
		}},
		hist: map[string][]*history.HistoryEvent{
			wfID: {{
				EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
				EventTime: timestamppb.New(now.Add(-5 * time.Minute)),
				Attributes: &history.HistoryEvent_WorkflowExecutionFailedEventAttributes{
					WorkflowExecutionFailedEventAttributes: &history.WorkflowExecutionFailedEventAttributes{
						Failure: &failure.Failure{
							Message: "activity error",
							FailureInfo: &failure.Failure_ActivityFailureInfo{
								ActivityFailureInfo: &failure.ActivityFailureInfo{
									ActivityType: &common.ActivityType{Name: "FetchDiff"},
								},
							},
							Cause: &failure.Failure{
								Message: "GitHub API rate limit reached",
							},
						},
					},
				},
			}},
		},
	}
	a := &Activities{
		Temporal: ft,
		Poller:   PollerConfig{UsageLimitCooldown: "1h"},
		Review:   ReviewConfig{Labels: testRules},
	}
	got, err := a.UsageLimitCooldowns(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, got, "FetchDiff GitHub rate-limit error must not trip LLM model cooldown")
}

func TestUsageLimitCooldownsExpiresAfterWindow(t *testing.T) {
	now := time.Now()
	wfID := ReviewWorkflowID("o/a", 1, "claude")
	ft := &fakeTemporal{
		failed: []*workflow.WorkflowExecutionInfo{{
			Execution: &common.WorkflowExecution{WorkflowId: wfID, RunId: "run-1"},
			Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			CloseTime: timestamppb.New(now.Add(-2 * time.Hour)),
		}},
		hist: map[string][]*history.HistoryEvent{
			wfID: usageLimitHistory(t, "claude-opus-5-5-high", now.Add(-2*time.Hour)),
		},
	}
	a := &Activities{
		Temporal: ft,
		Poller:   PollerConfig{UsageLimitCooldown: "1h"},
		Review:   ReviewConfig{Labels: testRules},
	}
	got, err := a.UsageLimitCooldowns(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestCheckProbeTargetsClassifiesWorkflowStates(t *testing.T) {
	now := time.Now()
	runningT := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 1, HeadSHA: "a"}, LabelKey: "m1", Model: "m-running"}
	completedT := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 2, HeadSHA: "b"}, LabelKey: "m2", Model: "m-completed"}
	usageLimitT := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 3, HeadSHA: "c"}, LabelKey: "claude", Model: "claude-opus-5-5-high"}
	otherFailT := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 4, HeadSHA: "d"}, LabelKey: "m4", Model: "m-other-fail"}
	errDescT := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 5, HeadSHA: "e"}, LabelKey: "m5", Model: "m-desc-err"}

	ft := &fakeTemporal{
		desc: map[string]*workflowservice.DescribeWorkflowExecutionResponse{
			runningT.Key(): {WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
				Execution: &common.WorkflowExecution{WorkflowId: runningT.Key(), RunId: "r1"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
			}},
			completedT.Key(): {WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
				Execution: &common.WorkflowExecution{WorkflowId: completedT.Key(), RunId: "r2"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			}},
			usageLimitT.Key(): {WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
				Execution: &common.WorkflowExecution{WorkflowId: usageLimitT.Key(), RunId: "r3"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
				CloseTime: timestamppb.New(now.Add(-5 * time.Second)),
			}},
			otherFailT.Key(): {WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
				Execution: &common.WorkflowExecution{WorkflowId: otherFailT.Key(), RunId: "r4"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
				CloseTime: timestamppb.New(now.Add(-5 * time.Second)),
			}},
		},
		descErr: map[string]error{
			errDescT.Key(): errors.New("transient rpc error"),
		},
		hist: map[string][]*history.HistoryEvent{
			usageLimitT.Key(): usageLimitHistory(t, usageLimitT.Model, now.Add(-5*time.Second)),
			otherFailT.Key(): {{
				EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
				EventTime: timestamppb.New(now.Add(-5 * time.Second)),
				Attributes: &history.HistoryEvent_WorkflowExecutionFailedEventAttributes{
					WorkflowExecutionFailedEventAttributes: &history.WorkflowExecutionFailedEventAttributes{
						Failure: &failure.Failure{Message: "diff fetch HTTP 404"},
					},
				},
			}},
		},
	}
	a := &Activities{
		Temporal: ft,
		Poller:   PollerConfig{UsageLimitCooldown: "1h"},
		Review:   ReviewConfig{Labels: testRules},
	}
	got, err := a.CheckProbeTargets(context.Background(), []ReviewTarget{runningT, completedT, usageLimitT, otherFailT, errDescT})
	require.NoError(t, err)
	require.Equal(t, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT, ft.lastFilter)
	require.Equal(t, ProbeStateRunning, got[cooldownKey(reviewerBackendCursor, runningT.Model)].State)
	require.Equal(t, ProbeStateReady, got[cooldownKey(reviewerBackendCursor, completedT.Model)].State)
	require.Equal(t, ProbeStateUsageLimit, got[cooldownKey(reviewerBackendCursor, usageLimitT.Model)].State)
	require.Greater(t, got[cooldownKey(reviewerBackendCursor, usageLimitT.Model)].Remaining, 50*time.Minute)
	require.Equal(t, ProbeStateReady, got[cooldownKey(reviewerBackendCursor, otherFailT.Model)].State)
	require.Equal(t, ProbeStateRunning, got[cooldownKey(reviewerBackendCursor, errDescT.Model)].State, "describe error must fail closed as running")
}

func TestPRPollerWaitsForProbeTerminalBeforeFanOut(t *testing.T) {
	prs := []PRInfo{
		{Repo: "o/a", PRNumber: 1, HeadSHA: "aaa", Title: "one", Labels: []string{LabelClaude, LabelDefault}},
		{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb", Title: "two", Labels: []string{LabelClaude, LabelDefault}},
	}
	listed := ListOpenPRsResult{Repos: []string{"o/a"}, PRs: prs, Targets: TargetsForPRs(prs, testRules), MaxDiffBytes: 500_000}
	require.Len(t, listed.Targets, 4) // pr1:default, pr1:claude, pr2:default, pr2:claude
	firstBatch := []ReviewTarget{listed.Targets[0], listed.Targets[1]}
	claudeOnly := []ReviewTarget{listed.Targets[1]}
	restGrok := []ReviewTarget{listed.Targets[2]}
	grokKey := cooldownKey(reviewerBackendCursor, "grok-4.7")
	claudeKey := cooldownKey(reviewerBackendCursor, "claude-opus-5-5-high")

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{}
	env.RegisterActivity(a)
	env.OnActivity(a.ListOpenPRs, mock.Anything).Return(listed, nil).Once()
	env.OnActivity(a.LastReviewedTargets, mock.Anything, listed.Targets).Return(map[string]Reviewed{}, nil).Once()
	env.OnActivity(a.UsageLimitCooldowns, mock.Anything, listed.Targets).Return(map[string]ModelCooldown{}, nil).Once()
	env.OnActivity(a.StartReviewTargets, mock.Anything, firstBatch).Return([]string{firstBatch[0].Key(), firstBatch[1].Key()}, nil).Once()

	// Tick 1 (15s): both probes still running -> neither rest batch launches.
	env.OnActivity(a.CheckProbeTargets, mock.Anything, firstBatch).Return(map[string]ProbeOutcome{
		grokKey:   {Backend: reviewerBackendCursor, Model: "grok-4.7", State: ProbeStateRunning},
		claudeKey: {Backend: reviewerBackendCursor, Model: "claude-opus-5-5-high", State: ProbeStateRunning},
	}, nil).Once()
	// Tick 2 (30s): grok completed, claude still running (e.g. slow FetchDiff + cold start) -> only grok fans out.
	env.OnActivity(a.CheckProbeTargets, mock.Anything, firstBatch).Return(map[string]ProbeOutcome{
		grokKey:   {Backend: reviewerBackendCursor, Model: "grok-4.7", State: ProbeStateReady},
		claudeKey: {Backend: reviewerBackendCursor, Model: "claude-opus-5-5-high", State: ProbeStateRunning},
	}, nil).Once()
	env.OnActivity(a.StartReviewTargets, mock.Anything, restGrok).Return([]string{restGrok[0].Key()}, nil).Once()
	// Tick 3 (45s): claude fails with usage_limit -> pr2:claude is skipped, never launched.
	env.OnActivity(a.CheckProbeTargets, mock.Anything, claudeOnly).Return(map[string]ProbeOutcome{
		claudeKey: {Backend: reviewerBackendCursor, Model: "claude-opus-5-5-high", State: ProbeStateUsageLimit, Remaining: 59 * time.Minute},
	}, nil).Once()

	env.ExecuteWorkflow(PRPollerWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var summary PollSummary
	require.NoError(t, env.GetWorkflowResult(&summary))
	require.Equal(t, []string{firstBatch[0].Key(), firstBatch[1].Key(), restGrok[0].Key()}, summary.Triggered)
	require.Equal(t, 1, summary.SkippedUsageLimit)
	require.Equal(t, 0, summary.Deferred)
	env.AssertExpectations(t)
}

func TestPRPollerDefersBatchWhenProbeStillRunningAtWaitCap(t *testing.T) {
	oldInterval, oldMax := usageLimitProbeInterval, usageLimitProbeMaxWait
	usageLimitProbeInterval = 15 * time.Second
	usageLimitProbeMaxWait = 30 * time.Second
	t.Cleanup(func() {
		usageLimitProbeInterval = oldInterval
		usageLimitProbeMaxWait = oldMax
	})

	prs := []PRInfo{
		{Repo: "o/a", PRNumber: 1, HeadSHA: "aaa", Labels: []string{LabelClaude}},
		{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb", Labels: []string{LabelClaude}},
	}
	listed := ListOpenPRsResult{Repos: []string{"o/a"}, PRs: prs, Targets: TargetsForPRs(prs, testRules), MaxDiffBytes: 500_000}
	firstBatch := []ReviewTarget{listed.Targets[0]}
	claudeKey := cooldownKey(reviewerBackendCursor, "claude-opus-5-5-high")

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{}
	env.RegisterActivity(a)
	env.OnActivity(a.ListOpenPRs, mock.Anything).Return(listed, nil).Once()
	env.OnActivity(a.LastReviewedTargets, mock.Anything, listed.Targets).Return(map[string]Reviewed{}, nil).Once()
	env.OnActivity(a.UsageLimitCooldowns, mock.Anything, listed.Targets).Return(map[string]ModelCooldown{}, nil).Once()
	env.OnActivity(a.StartReviewTargets, mock.Anything, firstBatch).Return([]string{firstBatch[0].Key()}, nil).Once()
	// Probe stays running through the entire wait cap: restBatch must NOT be launched.
	env.OnActivity(a.CheckProbeTargets, mock.Anything, firstBatch).Return(map[string]ProbeOutcome{
		claudeKey: {Backend: reviewerBackendCursor, Model: "claude-opus-5-5-high", State: ProbeStateRunning},
	}, nil).Twice()

	env.ExecuteWorkflow(PRPollerWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var summary PollSummary
	require.NoError(t, env.GetWorkflowResult(&summary))
	require.Equal(t, []string{firstBatch[0].Key()}, summary.Triggered)
	require.Equal(t, 0, summary.SkippedUsageLimit)
	require.Equal(t, 1, summary.Deferred)
	env.AssertExpectations(t)
}

func TestUsageLimitCooldownScopesByBackend(t *testing.T) {
	now := time.Now()
	details, err := converter.GetDefaultDataConverter().ToPayloads("gemini-3.1-pro-high", "antigravity")
	require.NoError(t, err)
	ft := &fakeTemporal{
		failed: []*workflow.WorkflowExecutionInfo{{
			Execution: &common.WorkflowExecution{WorkflowId: "review:o/a#1:antigravity", RunId: "r1"},
			Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			CloseTime: timestamppb.New(now.Add(-5 * time.Minute)),
		}},
		hist: map[string][]*history.HistoryEvent{
			"review:o/a#1:antigravity": {{
				EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
				EventTime: timestamppb.New(now.Add(-5 * time.Minute)),
				Attributes: &history.HistoryEvent_WorkflowExecutionFailedEventAttributes{
					WorkflowExecutionFailedEventAttributes: &history.WorkflowExecutionFailedEventAttributes{
						Failure: &failure.Failure{
							Message: "activity error",
							FailureInfo: &failure.Failure_ActivityFailureInfo{
								ActivityFailureInfo: &failure.ActivityFailureInfo{
									ActivityType: &common.ActivityType{Name: "RunReviewAgent"},
								},
							},
							Cause: &failure.Failure{
								Message: "reviewer usage limit",
								FailureInfo: &failure.Failure_ApplicationFailureInfo{
									ApplicationFailureInfo: &failure.ApplicationFailureInfo{
										Type:         ReviewerUsageLimitError,
										NonRetryable: true,
										Details:      details,
									},
								},
							},
						},
					},
				},
			}},
		},
	}
	a := &Activities{
		Temporal: ft,
		Poller:   PollerConfig{UsageLimitCooldown: "1h"},
		Review: ReviewConfig{
			Labels: []LabelRule{
				{Label: "agentic-review-default", Key: "default", Model: "gemini-3.1-pro-high", ReviewerBackend: "cursor"},
				{Label: "agentic-review-antigravity", Key: "antigravity", Model: "gemini-3.1-pro-high", ReviewerBackend: "antigravity"},
			},
		},
	}
	cooldowns, err := a.UsageLimitCooldowns(context.Background(), nil)
	require.NoError(t, err)
	require.Contains(t, cooldowns, cooldownKey("antigravity", "gemini-3.1-pro-high"))
	require.NotContains(t, cooldowns, cooldownKey("cursor", "gemini-3.1-pro-high"))

	cursorTarget := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb"}, LabelKey: "default", Model: "gemini-3.1-pro-high", Backend: "cursor"}
	agyTarget := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb"}, LabelKey: "antigravity", Model: "gemini-3.1-pro-high", Backend: "antigravity"}
	launch, skipped := SplitTargetsByCooldown([]ReviewTarget{cursorTarget, agyTarget}, cooldowns)
	require.Equal(t, []ReviewTarget{cursorTarget}, launch)
	require.Len(t, skipped, 1)
	require.Equal(t, "antigravity", skipped[0].Backend)
	require.Equal(t, "gemini-3.1-pro-high", skipped[0].Model)
}
