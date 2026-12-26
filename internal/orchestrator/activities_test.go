package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"agent-gateway/internal/telemetry"
)

func TestCleanForApproval(t *testing.T) {
	require.True(t, ReviewResult{}.CleanForApproval())
	require.True(t, ReviewResult{Findings: []ReviewFinding{{Severity: "info", Message: "nits"}}}.CleanForApproval())
	require.True(t, ReviewResult{Findings: []ReviewFinding{{Severity: "INFO", Message: "nits"}}}.CleanForApproval())
	require.False(t, ReviewResult{Findings: []ReviewFinding{{Severity: "warning", Message: "w"}}}.CleanForApproval())
	require.False(t, ReviewResult{Findings: []ReviewFinding{{Severity: "WARNING", Message: "w"}}}.CleanForApproval())
	require.False(t, ReviewResult{Findings: []ReviewFinding{{Severity: "error", Message: "e"}}}.CleanForApproval())
	require.False(t, ReviewResult{Findings: []ReviewFinding{{Severity: "Error", Message: "e"}}}.CleanForApproval())
	require.False(t, ReviewResult{Skipped: "empty diff"}.CleanForApproval())
	require.False(t, ReviewResult{Skipped: "too big", Findings: []ReviewFinding{{Severity: "info"}}}.CleanForApproval())
}

func TestRunReviewAgentCopiesApproveOnClean(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 1000, ReviewerCommand: []string{"sh", "-c", `cat >/dev/null; echo '{"summary":"ok","findings":[]}'`}}}
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.RunReviewAgent, ReviewRequest{Repo: "o/r", PRNumber: 1, Diff: "+x", LabelKey: "default", ApproveOnClean: true})
	require.NoError(t, err)
	var result ReviewResult
	require.NoError(t, future.Get(&result))
	require.True(t, result.ApproveOnClean)
}

func TestPostReviewApprovesCleanResults(t *testing.T) {
	for _, tc := range []struct {
		name     string
		findings []ReviewFinding
	}{
		{name: "zero findings"},
		{name: "info only", findings: []ReviewFinding{{File: "a.go", Severity: "info", Message: "note"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeGitHub(t)
			a := githubActivities(t, f)
			result := ReviewResult{
				Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "clean",
				Findings: tc.findings, LabelKey: "default", Label: LabelDefault, Model: "grok-4.7",
				ApproveOnClean: true,
			}
			require.NoError(t, a.postToGitHub(context.Background(), result))
			require.Equal(t, 1, f.posts)
			require.Equal(t, 1, f.approvalPosts)
			require.Equal(t, "abc1234deadbeef", f.lastApproval["commit_id"])
			require.Equal(t, "APPROVE", f.lastApproval["event"])
			require.Contains(t, f.lastApproval["body"], ApprovalMarker)
			require.Contains(t, f.lastApproval["body"], "grok-4.7")
			require.Contains(t, f.lastApproval["body"], LabelDefault)
			require.Contains(t, f.lastApproval["body"], "`abc1234deadb`")
		})
	}
}

func TestPostReviewDoesNotApproveWhenDisabled(t *testing.T) {
	f := newFakeGitHub(t)
	a := githubActivities(t, f)
	require.NoError(t, a.postToGitHub(context.Background(), ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "clean",
	}))
	require.Equal(t, 1, f.posts)
	require.Equal(t, 0, f.approvalPosts)
}

func TestPostReviewDirtyOrSkippedDismissesOwnApproval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result ReviewResult
		want   string
	}{
		{
			name: "warning",
			result: ReviewResult{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Summary: "warn",
				Findings: []ReviewFinding{{File: "a.go", Severity: "warning", Message: "w"}},
				LabelKey: "default", ApproveOnClean: true},
			want: "has warnings/errors",
		},
		{
			name: "error",
			result: ReviewResult{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Summary: "err",
				Findings: []ReviewFinding{{File: "a.go", Severity: "error", Message: "e"}},
				LabelKey: "default", ApproveOnClean: true},
			want: "has warnings/errors",
		},
		{
			name: "skipped",
			result: ReviewResult{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Summary: "Review skipped: empty diff",
				Skipped: "empty diff", LabelKey: "default", ApproveOnClean: true},
			want: "was skipped",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeGitHub(t)
			human := PullReview{ID: 1, Body: "LGTM", State: "APPROVED", CommitID: "aaaaaaa1111111"}
			human.User.Login = "human"
			forged := PullReview{ID: 4, Body: ApprovalMarker + "\nforged", State: "APPROVED", CommitID: "aaaaaaa1111111"}
			forged.User.Login = "attacker"
			f.reviews = []PullReview{
				human,
				botReview(2, ApprovalMarker+"\nours", "aaaaaaa1111111"),
				botReview(3, ApprovalMarkerFor("claude")+"\nclaude", "aaaaaaa1111111"),
				forged,
			}
			a := githubActivities(t, f)
			require.NoError(t, a.postToGitHub(context.Background(), tc.result))
			require.Equal(t, 0, f.approvalPosts)
			require.Equal(t, 1, f.dismissals)
			require.Contains(t, f.lastDismiss["message"], "bbbbbbb22222")
			require.Contains(t, f.lastDismiss["message"], tc.want)
			require.Equal(t, "APPROVED", f.reviews[0].State, "human approval must stay")
			require.Equal(t, "DISMISSED", f.reviews[1].State)
			require.Equal(t, "APPROVED", f.reviews[2].State, "other label approval must stay")
			require.Equal(t, "APPROVED", f.reviews[3].State, "foreign marker approval must stay")
		})
	}
}

func TestPostReviewIgnoresForeignApprovalMarker(t *testing.T) {
	f := newFakeGitHub(t)
	forged := PullReview{ID: 9, Body: ApprovalMarker + "\nforged", State: "APPROVED", CommitID: "abc1234deadbeef"}
	forged.User.Login = "attacker"
	f.reviews = []PullReview{forged}
	a := githubActivities(t, f)
	require.NoError(t, a.postToGitHub(context.Background(), ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "clean",
		LabelKey: "default", Label: LabelDefault, Model: "grok-4.7", ApproveOnClean: true,
	}))
	require.Equal(t, 1, f.approvalPosts, "a foreign approval marker must not skip AgentFlow's APPROVE")
}

func TestPostReviewDismissesStaleOwnApprovalOnNewHead(t *testing.T) {
	f := newFakeGitHub(t)
	f.reviews = []PullReview{botReview(2, ApprovalMarker+"\nours", "aaaaaaa1111111")}
	a := githubActivities(t, f)
	require.NoError(t, a.postToGitHub(context.Background(), ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Summary: "clean",
		LabelKey: "default", Label: LabelDefault, Model: "grok-4.7", ApproveOnClean: true,
	}))
	require.Equal(t, 1, f.dismissals)
	require.Equal(t, "DISMISSED", f.reviews[0].State)
	require.Equal(t, 1, f.approvalPosts)
	require.Equal(t, "bbbbbbb2222222", f.lastApproval["commit_id"])
}

func TestPostReviewApprovalIsIdempotentForHeadSHA(t *testing.T) {
	f := newFakeGitHub(t)
	a := githubActivities(t, f)
	result := ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "clean",
		LabelKey: "default", Label: LabelDefault, Model: "grok-4.7", ApproveOnClean: true,
	}
	require.NoError(t, a.postToGitHub(context.Background(), result))
	require.Equal(t, 1, f.approvalPosts)
	require.NoError(t, a.postToGitHub(context.Background(), result))
	require.Equal(t, 1, f.approvalPosts, "must not submit a duplicate APPROVE for the same head SHA")
	require.Equal(t, 0, f.dismissals)
}

func TestPostReviewPerLabelApproveOnClean(t *testing.T) {
	f := newFakeGitHub(t)
	a := githubActivities(t, f)
	ctx := context.Background()

	require.NoError(t, a.postToGitHub(ctx, ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "d",
		LabelKey: "default", Label: LabelDefault, Model: "grok-4.7", ApproveOnClean: true,
	}))
	require.Equal(t, 1, f.approvalPosts)
	require.Contains(t, f.lastApproval["body"], ApprovalMarker)

	require.NoError(t, a.postToGitHub(ctx, ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "c",
		LabelKey: "claude", Label: LabelClaude, Model: "claude-opus-5-5-high", ApproveOnClean: false,
	}))
	require.Equal(t, 1, f.approvalPosts, "claude override false must not approve")

	require.NoError(t, a.postToGitHub(ctx, ReviewResult{
		Repo: "o/r", PRNumber: 8, HeadSHA: "abc1234deadbeef", Summary: "c",
		LabelKey: "claude", Label: LabelClaude, Model: "claude-opus-5-5-high", ApproveOnClean: true,
	}))
	require.Equal(t, 2, f.approvalPosts)
	require.Contains(t, f.lastApproval["body"], ApprovalMarkerFor("claude"))
}

func runReviewer(t *testing.T, script string) error {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 1000, ReviewerCommand: []string{"sh", "-c", script}}}
	env.RegisterActivity(a)
	_, err := env.ExecuteActivity(a.RunReviewAgent, ReviewRequest{Repo: "o/r", PRNumber: 1, Diff: "+x"})
	return err
}

func nonRetryable(err error) bool {
	var appErr *temporal.ApplicationError
	return errors.As(err, &appErr) && appErr.NonRetryable()
}

func TestRunReviewAgentValidJSON(t *testing.T) {
	require.NoError(t, runReviewer(t, `cat >/dev/null; echo '{"summary":"ok","findings":[]}'`))
}

func TestRunReviewAgentInvalidJSONIsNonRetryable(t *testing.T) {
	err := runReviewer(t, `cat >/dev/null; echo 'not json'`)
	require.Error(t, err)
	require.True(t, nonRetryable(err), "%v", err)
}

func TestRunReviewAgentExit3IsNonRetryable(t *testing.T) {
	err := runReviewer(t, `cat >/dev/null; echo 'bad verdict' >&2; exit 3`)
	require.True(t, nonRetryable(err), "%v", err)
	require.Contains(t, err.Error(), "bad verdict")
}

func TestRunReviewAgentExit1IsRetryable(t *testing.T) {
	err := runReviewer(t, `cat >/dev/null; exit 1`)
	require.Error(t, err)
	require.False(t, nonRetryable(err))
}

func TestRunReviewAgentUsageLimitIsNonRetryable(t *testing.T) {
	err := runReviewer(t, `cat >/dev/null; echo 'usage limit reached for opus' >&2; exit 1`)
	require.Error(t, err)
	require.True(t, nonRetryable(err), "%v", err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, ReviewerUsageLimitError, appErr.Type())
}

func TestRunReviewAgentExit4UsageLimitIsNonRetryable(t *testing.T) {
	err := runReviewer(t, `cat >/dev/null; echo 'quota exceeded' >&2; exit 4`)
	require.Error(t, err)
	require.True(t, nonRetryable(err), "%v", err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, ReviewerUsageLimitError, appErr.Type())
}

func TestRunReviewAgentTransientFailureStaysRetryable(t *testing.T) {
	err := runReviewer(t, `cat >/dev/null; echo 'connection reset by peer' >&2; exit 1`)
	require.Error(t, err)
	require.False(t, nonRetryable(err), "%v", err)
}

func TestFormatCommentHasMarkerAndSHA(t *testing.T) {
	body := formatComment(ReviewResult{HeadSHA: "0123456789abcdef", Summary: "s"})
	require.Contains(t, body, ReviewMarker)
	require.Equal(t, "0123456789abcdef", HeadSHAFromComment(body))
	_ = context.Background()
}

func TestRunReviewAgentDoesNotInheritGitHubToken(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "super-secret-token")
	t.Setenv("WEBHOOK_TOKEN", "webhook-secret")
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 1000, ReviewerCommand: []string{"sh", "-c",
		`cat >/dev/null; if [ -n "$GITHUB_TOKEN$WEBHOOK_TOKEN" ]; then echo leaked >&2; exit 1; fi; echo '{"summary":"clean","findings":[]}'`}}}
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.RunReviewAgent, ReviewRequest{Repo: "o/r", PRNumber: 1, Diff: "+x"})
	require.NoError(t, err)
	var result ReviewResult
	require.NoError(t, future.Get(&result))
	require.Equal(t, "clean", result.Summary)
}

func TestFetchDiffRewritesGitHubURLToRequestedPR(t *testing.T) {
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("diff --git a/a b/a\n"))
	}))
	defer srv.Close()
	t.Setenv("GITHUB_TOKEN", "tok")
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 1000, Sink: SinkConfig{Type: "github", APIBase: srv.URL}}}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.FetchDiff, ReviewRequest{
		Repo: "o/r", PRNumber: 8, DiffURL: srv.URL + "/repos/other/private/pulls/1",
	})
	require.NoError(t, err)
	var diff string
	require.NoError(t, future.Get(&diff))
	require.Equal(t, "/repos/o/r/pulls/8", gotPath)
	require.Equal(t, "Bearer tok", gotAuth)
	require.Contains(t, diff, "diff --git")
}

func TestRunReviewAgentPassesConfiguredReviewerTimeout(t *testing.T) {
	t.Setenv("CURSOR_REVIEW_TIMEOUT", "8m")
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 1000, ReviewerTimeout: "12m0s", ReviewerCommand: []string{"sh", "-c",
		`cat >/dev/null; printf '{"summary":"%s","findings":[]}' "$CURSOR_REVIEW_TIMEOUT"`}}}
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.RunReviewAgent, ReviewRequest{Repo: "o/r", PRNumber: 1, Diff: "+x"})
	require.NoError(t, err)
	var result ReviewResult
	require.NoError(t, future.Get(&result))
	require.Equal(t, "12m0s", result.Summary)
}

func TestRunReviewAgentSuccessEmitsSpans(t *testing.T) {
	sr, cleanup := telemetry.SetupTest()
	defer cleanup()
	require.NoError(t, runReviewer(t, `cat >/dev/null; echo '{"summary":"ok","findings":[]}'`))
	names := telemetry.EndedNames(sr)
	require.Contains(t, names, telemetry.SpanAttemptStarted)
	require.Contains(t, names, telemetry.SpanAttemptFinished)
	require.Contains(t, names, telemetry.SpanInvokeAgent)
	require.Contains(t, names, telemetry.SpanReviewerSubproc)
	require.Contains(t, names, telemetry.SpanReviewerParse)
	attrs := telemetry.AttrsOf(sr, telemetry.SpanInvokeAgent)
	require.Equal(t, "o/r", attrs[telemetry.AttrRepo])
	require.Equal(t, "1", attrs[telemetry.AttrPRNumber])
	require.Equal(t, telemetry.OutcomeReviewedClean, attrs[telemetry.AttrOutcome])
}

func TestRunReviewAgentErrorClassAndPrivacy(t *testing.T) {
	sr, cleanup := telemetry.SetupTest()
	defer cleanup()
	t.Setenv("GITHUB_TOKEN", "ghp_SYNTHETICTESTTOKEN_DO_NOT_USE_ABCD")
	err := runReviewer(t, `cat >/dev/null; echo 'usage limit reached for opus ghp_SYNTHETICTESTTOKEN_DO_NOT_USE_ABCD' >&2; exit 1`)
	require.Error(t, err)
	require.True(t, nonRetryable(err), "%v", err)
	dump := telemetry.DumpAttrs(sr)
	require.NotContains(t, dump, "ghp_SYNTHETICTESTTOKEN_DO_NOT_USE_ABCD")
	require.NotContains(t, dump, "+x")
	finished := telemetry.AttrsOf(sr, telemetry.SpanAttemptFinished)
	require.Equal(t, telemetry.ClassUsageLimit, finished[telemetry.AttrErrorClass])
	require.Equal(t, telemetry.OutcomeUsageLimited, finished[telemetry.AttrOutcome])
}

func TestDisabledTracingDoesNotBreakReview(t *testing.T) {
	// Default handle is a no-op (no SetupTest).
	require.NoError(t, runReviewer(t, `cat >/dev/null; echo '{"summary":"ok","findings":[]}'`))
}

func TestBrokenExporterDoesNotBreakReview(t *testing.T) {
	defer telemetry.SetupBroken()()
	require.NoError(t, runReviewer(t, `cat >/dev/null; echo '{"summary":"ok","findings":[]}'`))
}

func TestFetchDiffSpanOmitsBody(t *testing.T) {
	sr, cleanup := telemetry.SetupTest()
	defer cleanup()
	diff := "+++ b/secret.go\n+API_KEY=super-secret-diff-body\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(diff))
	}))
	defer srv.Close()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 10000}}
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.FetchDiff, ReviewRequest{Repo: "o/r", PRNumber: 9, DiffURL: srv.URL, HeadSHA: "abc"})
	require.NoError(t, err)
	var got string
	require.NoError(t, future.Get(&got))
	require.Equal(t, diff, got)
	dump := telemetry.DumpAttrs(sr)
	require.NotContains(t, dump, "super-secret-diff-body")
	require.NotContains(t, dump, "API_KEY=")
	attrs := telemetry.AttrsOf(sr, telemetry.SpanDiffFetch)
	require.Equal(t, "200", attrs[telemetry.AttrHTTPStatus])
	require.NotEmpty(t, attrs[telemetry.AttrDiffSHA256])
}

func TestPostReviewFileSinkOutcome(t *testing.T) {
	sr, cleanup := telemetry.SetupTest()
	defer cleanup()
	dir := t.TempDir()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{Sink: SinkConfig{Type: "file", Dir: dir}}}
	env.RegisterActivity(a)
	res := ReviewResult{Repo: "o/r", PRNumber: 1, Summary: "s", Findings: []ReviewFinding{{File: "a.go", Severity: "error", Message: "do not put me in a span"}}}
	_, err := env.ExecuteActivity(a.PostReview, res)
	require.NoError(t, err)
	dump := telemetry.DumpAttrs(sr)
	require.NotContains(t, dump, "do not put me in a span")
	require.Equal(t, telemetry.OutcomeReviewed, telemetry.AttrsOf(sr, telemetry.SpanReviewOutcome)[telemetry.AttrOutcome])
}
