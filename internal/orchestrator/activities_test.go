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
)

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
