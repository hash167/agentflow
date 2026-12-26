package orchestrator

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func TestFindingsFromCommentPrefersMarker(t *testing.T) {
	body := formatComment(ReviewResult{
		HeadSHA: "aaaaaaaaaaaaaaaa",
		Summary: "found issues",
		Findings: []ReviewFinding{
			{File: "a.go", Line: 3, Severity: "error", Message: "nil deref"},
			{File: "b.go", Severity: "warning", Message: "unchecked -- error"},
		},
	})
	require.Equal(t, "aaaaaaaaaaaaaaaa", HeadSHAFromComment(body))
	got := FindingsFromComment(body)
	require.Equal(t, []ReviewFinding{
		{File: "a.go", Line: 3, Severity: "error", Message: "nil deref"},
		{File: "b.go", Severity: "warning", Message: "unchecked -- error"},
	}, got)
}

func TestFindingsFromCommentParsesLegacyBullets(t *testing.T) {
	body := ReviewMarker + "\n<!-- agentflow-head: bbbbbbb2222222 -->\n## Agent code review\n\nneeds work\n\n" +
		"- **error** `a.go:3` — bug\n" +
		"- **warning** `pkg/b.go` — racy map\n" +
		"- **info** `README.md:10` — typo\n"
	require.Equal(t, "bbbbbbb2222222", HeadSHAFromComment(body))
	require.Equal(t, []ReviewFinding{
		{File: "a.go", Line: 3, Severity: "error", Message: "bug"},
		{File: "pkg/b.go", Severity: "warning", Message: "racy map"},
		{File: "README.md", Line: 10, Severity: "info", Message: "typo"},
	}, FindingsFromComment(body))
}

func TestFindingsFromCommentEmpty(t *testing.T) {
	body := formatComment(ReviewResult{HeadSHA: "abc1234", Summary: "clean"})
	require.Empty(t, FindingsFromComment(body))
	require.Equal(t, "abc1234", HeadSHAFromComment(body))
}

type fakeCompareGitHub struct {
	srv          *httptest.Server
	comments     []issueComment
	compareJSON  map[string]CompareStatus
	compareDiff  map[string]string
	compareFail  map[string]int
	compareCalls int
}

func newFakeCompareGitHub(t *testing.T) *fakeCompareGitHub {
	f := &fakeCompareGitHub{
		compareJSON: map[string]CompareStatus{},
		compareDiff: map[string]string{},
		compareFail: map[string]int{},
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeCompareGitHub) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer tok" {
		w.WriteHeader(401)
		return
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/user":
		_ = json.NewEncoder(w).Encode(map[string]string{"login": fakeGitHubLogin})
	case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/issues/8/comments":
		_ = json.NewEncoder(w).Encode(f.comments)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/o/r/compare/"):
		f.compareCalls++
		spec := strings.TrimPrefix(r.URL.Path, "/repos/o/r/compare/")
		if status, ok := f.compareFail[spec]; ok {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"message":"compare failed"}`)
			return
		}
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			diff, ok := f.compareDiff[spec]
			if !ok {
				w.WriteHeader(404)
				return
			}
			_, _ = io.WriteString(w, diff)
			return
		}
		status, ok := f.compareJSON[spec]
		if !ok {
			w.WriteHeader(404)
			_, _ = io.WriteString(w, `{"message":"not found"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(status)
	default:
		w.WriteHeader(404)
	}
}

func followUpActivities(t *testing.T, f *fakeCompareGitHub) *Activities {
	t.Setenv("GITHUB_TOKEN", "tok")
	return &Activities{Review: ReviewConfig{
		MaxDiffBytes:    10000,
		ReviewerCommand: []string{"sh", "-c", `cat >/dev/null; echo '{"summary":"ok","findings":[]}'`},
		Sink:            SinkConfig{Type: "github", APIBase: f.srv.URL},
	}}
}

func runPrepareFollowUp(t *testing.T, a *Activities, request ReviewRequest) ReviewRequest {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.PrepareFollowUp, request)
	require.NoError(t, err)
	var out ReviewRequest
	require.NoError(t, future.Get(&out))
	return out
}

func TestPrepareFollowUpFirstReview(t *testing.T) {
	f := newFakeCompareGitHub(t)
	a := followUpActivities(t, f)
	req := ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"}
	got := runPrepareFollowUp(t, a, req)
	require.Empty(t, got.ReviewKind)
	require.Empty(t, got.PreviousHeadSHA)
	require.Empty(t, got.DeltaDiff)
	require.Equal(t, "full-pr-diff", got.Diff)
	require.Equal(t, 0, f.compareCalls)
}

func TestPrepareFollowUpDeltaReview(t *testing.T) {
	f := newFakeCompareGitHub(t)
	prev := formatComment(ReviewResult{
		HeadSHA:  "aaaaaaa1111111",
		Summary:  "needs work",
		Findings: []ReviewFinding{{File: "a.go", Line: 4, Severity: "warning", Message: "leak"}},
		LabelKey: "default",
	})
	f.comments = []issueComment{botComment(1, prev)}
	f.compareJSON["aaaaaaa1111111...bbbbbbb2222222"] = CompareStatus{Status: "ahead", AheadBy: 1}
	f.compareDiff["aaaaaaa1111111...bbbbbbb2222222"] = "delta-diff"
	a := followUpActivities(t, f)

	req := ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"}
	got := runPrepareFollowUp(t, a, req)
	require.Equal(t, ReviewKindDelta, got.ReviewKind)
	require.Equal(t, "aaaaaaa1111111", got.PreviousHeadSHA)
	require.Equal(t, []ReviewFinding{{File: "a.go", Line: 4, Severity: "warning", Message: "leak"}}, got.PreviousFindings)
	require.Equal(t, "delta-diff", got.DeltaDiff)
	require.Equal(t, "full-pr-diff", got.Diff)
}

func TestPrepareFollowUpForcePushFallsBackToFullReview(t *testing.T) {
	f := newFakeCompareGitHub(t)
	f.comments = []issueComment{botComment(1, formatComment(ReviewResult{
		HeadSHA: "aaaaaaa1111111", Summary: "old", LabelKey: "default",
		Findings: []ReviewFinding{{File: "a.go", Line: 1, Severity: "error", Message: "bug"}},
	}))}
	f.compareJSON["aaaaaaa1111111...bbbbbbb2222222"] = CompareStatus{Status: "diverged", AheadBy: 2, BehindBy: 1}
	a := followUpActivities(t, f)

	got := runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Empty(t, got.ReviewKind)
	require.Empty(t, got.DeltaDiff)
	require.Empty(t, got.PreviousHeadSHA)
	require.Equal(t, "full-pr-diff", got.Diff)
}

func TestPrepareFollowUpCompareFailureFallsBackToFullReview(t *testing.T) {
	f := newFakeCompareGitHub(t)
	f.comments = []issueComment{botComment(1, formatComment(ReviewResult{
		HeadSHA: "aaaaaaa1111111", Summary: "old", LabelKey: "default",
	}))}
	f.compareFail["aaaaaaa1111111...bbbbbbb2222222"] = 500
	a := followUpActivities(t, f)

	got := runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Empty(t, got.ReviewKind)
	require.Equal(t, "full-pr-diff", got.Diff)
}

func TestPrepareFollowUpSkippedPriorReviewFallsBack(t *testing.T) {
	f := newFakeCompareGitHub(t)
	f.comments = []issueComment{botComment(1, formatComment(ReviewResult{
		HeadSHA: "aaaaaaa1111111", Summary: "Review skipped: diff too large", Skipped: "diff too large", LabelKey: "default",
	}))}
	a := followUpActivities(t, f)
	got := runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Empty(t, got.ReviewKind)
	require.Equal(t, 0, f.compareCalls)
}

func TestRunReviewAgentSendsDeltaPayload(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 10000, ReviewerCommand: []string{"sh", "-c",
		`payload=$(cat); printf '%s' "$payload" | grep -q '"reviewKind":"delta"' && printf '%s' "$payload" | grep -q '"diff":"delta-diff"' && printf '%s' "$payload" | grep -q 'previousHeadSha' && echo '{"summary":"delta","findings":[]}'`}}}
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.RunReviewAgent, ReviewRequest{
		Repo: "o/r", PRNumber: 1, Diff: "full-pr-diff", ReviewKind: ReviewKindDelta,
		PreviousHeadSHA: "aaaaaaa1111111", DeltaDiff: "delta-diff",
		PreviousFindings: []ReviewFinding{{File: "a.go", Line: 1, Severity: "error", Message: "bug"}},
	})
	require.NoError(t, err)
	var result ReviewResult
	require.NoError(t, future.Get(&result))
	require.Equal(t, "delta", result.Summary)
}

func TestRunReviewAgentBudgetsDeltaDiff(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 20, ReviewerCommand: []string{"sh", "-c",
		`cat >/dev/null; echo '{"summary":"ok","findings":[]}'`}}}
	env.RegisterActivity(a)
	future, err := env.ExecuteActivity(a.RunReviewAgent, ReviewRequest{
		Repo: "o/r", PRNumber: 1, Diff: strings.Repeat("x", 50), ReviewKind: ReviewKindDelta,
		DeltaDiff: "short",
	})
	require.NoError(t, err)
	var result ReviewResult
	require.NoError(t, future.Get(&result))
	require.Empty(t, result.Skipped)
}

func TestSameSHA(t *testing.T) {
	require.True(t, sameSHA("Abcdef1", "abcdef1"))
	require.True(t, sameSHA("abcdef123456", "abcdef1"))
	require.False(t, sameSHA("abcdef1", "fffffff"))
}

func TestPrepareFollowUpDoesNotTreatQuotedSkipTextAsSkipped(t *testing.T) {
	f := newFakeCompareGitHub(t)
	prev := formatComment(ReviewResult{
		HeadSHA: "aaaaaaa1111111",
		Summary: `Reviewed followup.go where "Review skipped:" is checked.`,
		Findings: []ReviewFinding{
			{File: "internal/orchestrator/followup.go", Line: 66, Severity: "info", Message: `checks "Review skipped:"`},
		},
		LabelKey: "default",
	})
	f.comments = []issueComment{botComment(1, prev)}
	f.compareJSON["aaaaaaa1111111...bbbbbbb2222222"] = CompareStatus{Status: "ahead", AheadBy: 1}
	f.compareDiff["aaaaaaa1111111...bbbbbbb2222222"] = "delta-diff"
	a := followUpActivities(t, f)

	got := runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Equal(t, ReviewKindDelta, got.ReviewKind)
	require.Equal(t, "delta-diff", got.DeltaDiff)
}

func TestPrepareFollowUpSkippedTrailerAndQuotedMarker(t *testing.T) {
	skippedComment := formatComment(ReviewResult{
		HeadSHA: "aaaaaaa1111111", Summary: "Review skipped: diff too large", Skipped: "diff too large", LabelKey: "default",
	})
	require.Contains(t, skippedComment, SkippedMarker)

	// A real skipped comment with the dedicated trailer falls back to full review.
	f := newFakeCompareGitHub(t)
	f.comments = []issueComment{botComment(1, skippedComment)}
	a := followUpActivities(t, f)
	got := runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Empty(t, got.ReviewKind)
	require.Equal(t, 0, f.compareCalls)

	// Legacy skipped comments without SkippedMarker still fall back to full review.
	legacy := strings.ReplaceAll(skippedComment, SkippedMarker, "")
	f.comments = []issueComment{botComment(1, legacy)}
	got = runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Empty(t, got.ReviewKind)
	require.Equal(t, 0, f.compareCalls)

	// A completed review whose summary or findings quote SkippedMarker still delta-reviews.
	completedQuotingMarker := formatComment(ReviewResult{
		HeadSHA: "aaaaaaa1111111",
		Summary: "Checked skip marker handling:\n" + SkippedMarker + "\nLooks good.",
		Findings: []ReviewFinding{
			{File: "internal/orchestrator/followup.go", Line: 66, Severity: "info", Message: "quotes " + SkippedMarker},
		},
		LabelKey: "default",
	})
	f.comments = []issueComment{botComment(1, completedQuotingMarker)}
	f.compareJSON["aaaaaaa1111111...bbbbbbb2222222"] = CompareStatus{Status: "ahead", AheadBy: 1}
	f.compareDiff["aaaaaaa1111111...bbbbbbb2222222"] = "delta-diff"
	got = runPrepareFollowUp(t, a, ReviewRequest{Repo: "o/r", PRNumber: 8, HeadSHA: "bbbbbbb2222222", Diff: "full-pr-diff", LabelKey: "default"})
	require.Equal(t, ReviewKindDelta, got.ReviewKind)
	require.Equal(t, "delta-diff", got.DeltaDiff)
}
