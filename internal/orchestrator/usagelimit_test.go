package orchestrator

import (
	"context"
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
	failed []*workflow.WorkflowExecutionInfo
	hist   map[string][]*history.HistoryEvent
	desc   map[string]*workflowservice.DescribeWorkflowExecutionResponse
}

func (f *fakeTemporal) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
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
func (f *fakeTemporal) GetWorkflowHistory(_ context.Context, workflowID, _ string, _ bool, _ enums.HistoryEventFilterType) client.HistoryEventIterator {
	return &fakeHistoryIter{events: f.hist[workflowID]}
}
func (f *fakeTemporal) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return &workflowservice.ListWorkflowExecutionsResponse{Executions: f.failed}, nil
}

func usageLimitHistory(t *testing.T, model string, failedAt time.Time) []*history.HistoryEvent {
	t.Helper()
	payload, err := converter.GetDefaultDataConverter().ToPayloads(ReviewRequest{Repo: "o/a", PRNumber: 1, Model: model})
	require.NoError(t, err)
	return []*history.HistoryEvent{
		{
			EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
			EventTime: timestamppb.New(failedAt.Add(-time.Second)),
			Attributes: &history.HistoryEvent_WorkflowExecutionStartedEventAttributes{
				WorkflowExecutionStartedEventAttributes: &history.WorkflowExecutionStartedEventAttributes{Input: payload},
			},
		},
		{
			EventType: enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
			EventTime: timestamppb.New(failedAt),
			Attributes: &history.HistoryEvent_WorkflowExecutionFailedEventAttributes{
				WorkflowExecutionFailedEventAttributes: &history.WorkflowExecutionFailedEventAttributes{
					Failure: &failure.Failure{
						Message: "activity error",
						Cause: &failure.Failure{
							Message: "reviewer usage limit",
							FailureInfo: &failure.Failure_ApplicationFailureInfo{
								ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: ReviewerUsageLimitError, NonRetryable: true},
							},
						},
					},
				},
			},
		},
	}
}

func TestUsageLimitCooldownsReadsTemporalFailureHistory(t *testing.T) {
	now := time.Now()
	wfID := ReviewWorkflowID("o/a", 1, "claude")
	ft := &fakeTemporal{
		failed: []*workflow.WorkflowExecutionInfo{{
			Execution: &common.WorkflowExecution{WorkflowId: wfID, RunId: "run-1"},
			Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
			CloseTime: timestamppb.New(now.Add(-10 * time.Minute)),
		}},
		hist: map[string][]*history.HistoryEvent{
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
	cd, ok := got[cooldownKey(reviewerBackendCursor, "claude-opus-5-5-high")]
	require.True(t, ok, "%v", got)
	require.Equal(t, "claude-opus-5-5-high", cd.Model)
	require.Greater(t, cd.Remaining, 40*time.Minute)

	_, grokBlocked := got[cooldownKey(reviewerBackendCursor, "grok-4.7")]
	require.False(t, grokBlocked)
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

func TestStartReviewTargetsProbesFirstUsageLimitAndSkipsRest(t *testing.T) {
	old := usageLimitProbeTimeout
	usageLimitProbeTimeout = 20 * time.Millisecond
	t.Cleanup(func() { usageLimitProbeTimeout = old })

	first := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 1, HeadSHA: "aaa", Title: "one"}, LabelKey: "claude", Label: LabelClaude, Model: "claude-opus-5-5-high"}
	second := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb", Title: "two"}, LabelKey: "claude", Label: LabelClaude, Model: "claude-opus-5-5-high"}
	other := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 3, HeadSHA: "ccc", Title: "three"}, LabelKey: "default", Label: LabelDefault, Model: "grok-4.7"}

	started := []string{}
	ft := &probeTemporal{
		recordingTemporal: recordingTemporal{
			fakeTemporal: fakeTemporal{
				hist: map[string][]*history.HistoryEvent{
					first.Key(): usageLimitHistory(t, first.Model, time.Now()),
				},
			},
			started: &started,
		},
		firstID: first.Key(),
	}
	a := &Activities{Temporal: ft, TaskQueue: "code-review", Poller: PollerConfig{UsageLimitCooldown: "1h"}, Review: ReviewConfig{Labels: testRules, Sink: SinkConfig{APIBase: "https://api.github.com"}}}
	got, err := a.StartReviewTargets(context.Background(), []ReviewTarget{first, second, other})
	require.NoError(t, err)
	require.Equal(t, []string{first.Key(), other.Key()}, started)
	require.Len(t, got, 2)
}

type recordingTemporal struct {
	fakeTemporal
	started *[]string
}

func (f *recordingTemporal) SignalWithStartWorkflow(_ context.Context, workflowID, _ string, _ interface{}, _ client.StartWorkflowOptions, _ interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	*f.started = append(*f.started, workflowID)
	return nil, nil
}

// probeTemporal reports the first launched review as FAILED with a usage
// limit only after that workflow has been started, so the cooldown check
// does not skip it before the probe runs.
type probeTemporal struct {
	recordingTemporal
	firstID string
}

func (f *probeTemporal) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	started := false
	for _, id := range *f.started {
		if id == workflowID {
			started = true
			break
		}
	}
	if workflowID == f.firstID && started {
		return &workflowservice.DescribeWorkflowExecutionResponse{
			WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
				Execution: &common.WorkflowExecution{WorkflowId: workflowID, RunId: "run-1"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
				CloseTime: timestamppb.New(time.Now()),
			},
		}, nil
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{
			Execution: &common.WorkflowExecution{WorkflowId: workflowID, RunId: "run"},
			Status:    enums.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
	}, nil
}

func TestStartReviewTargetsSkipsModelsAlreadyInCooldown(t *testing.T) {
	opus := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 1, HeadSHA: "aaa"}, LabelKey: "claude", Model: "claude-opus-5-5-high"}
	grok := ReviewTarget{PRInfo: PRInfo{Repo: "o/a", PRNumber: 2, HeadSHA: "bbb"}, LabelKey: "default", Model: "grok-4.7"}
	wfID := ReviewWorkflowID("o/x", 9, "claude")
	started := []string{}
	ft := &recordingTemporal{
		fakeTemporal: fakeTemporal{
			failed: []*workflow.WorkflowExecutionInfo{{
				Execution: &common.WorkflowExecution{WorkflowId: wfID, RunId: "run-9"},
				Status:    enums.WORKFLOW_EXECUTION_STATUS_FAILED,
				CloseTime: timestamppb.New(time.Now().Add(-5 * time.Minute)),
			}},
			hist: map[string][]*history.HistoryEvent{
				wfID: usageLimitHistory(t, opus.Model, time.Now().Add(-5*time.Minute)),
			},
			desc: map[string]*workflowservice.DescribeWorkflowExecutionResponse{
				grok.Key(): {WorkflowExecutionInfo: &workflow.WorkflowExecutionInfo{Status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING}},
			},
		},
		started: &started,
	}
	old := usageLimitProbeTimeout
	usageLimitProbeTimeout = 5 * time.Millisecond
	t.Cleanup(func() { usageLimitProbeTimeout = old })
	a := &Activities{Temporal: ft, TaskQueue: "code-review", Poller: PollerConfig{UsageLimitCooldown: "1h"}, Review: ReviewConfig{Labels: testRules}}
	_, err := a.StartReviewTargets(context.Background(), []ReviewTarget{opus, grok})
	require.NoError(t, err)
	require.Equal(t, []string{grok.Key()}, started)
}
