package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.temporal.io/sdk/activity"
)

// PrepareFollowUp detects a re-review of a PR that AgentFlow already
// commented on. When the previous head is still an ancestor of the new
// head, it attaches the prior findings and the commit delta. Force-pushes,
// rebases, missing SHAs, skipped prior reviews, and compare failures fall
// back to a full-diff review.
func (a *Activities) PrepareFollowUp(ctx context.Context, request ReviewRequest) (ReviewRequest, error) {
	request.ReviewKind = ""
	request.PreviousHeadSHA = ""
	request.PreviousFindings = nil
	request.DeltaDiff = ""

	if request.HeadSHA == "" || request.PRNumber == 0 || request.Repo == "" {
		return request, nil
	}

	prevSHA, findings, skipped, err := a.previousReview(ctx, request)
	if err != nil {
		return request, err
	}
	if prevSHA == "" || skipped || sameSHA(prevSHA, request.HeadSHA) {
		return request, nil
	}

	delta, ok := a.commitDelta(ctx, request.Repo, prevSHA, request.HeadSHA)
	if !ok {
		activity.GetLogger(ctx).Info("follow-up compare unavailable; falling back to full review",
			"repo", request.Repo, "pr", request.PRNumber, "previous", prevSHA, "head", request.HeadSHA)
		return request, nil
	}

	request.ReviewKind = ReviewKindDelta
	request.PreviousHeadSHA = prevSHA
	request.PreviousFindings = findings
	request.DeltaDiff = delta
	return request, nil
}

func (a *Activities) previousReview(ctx context.Context, request ReviewRequest) (sha string, findings []ReviewFinding, skipped bool, err error) {
	if a.Review.Sink.Type == "github" {
		gh, ghErr := a.github()
		if ghErr != nil {
			// No token: cannot look up the prior comment, so review the full diff.
			return "", nil, false, nil
		}
		comment, findErr := gh.FindReviewComment(ctx, request.Repo, request.PRNumber, MarkerFor(request.LabelKey))
		if findErr != nil {
			return "", nil, false, asTemporalError(findErr)
		}
		if comment == nil {
			return "", nil, false, nil
		}
		body := comment.Body
		skipped := strings.Contains(body, SkippedMarker) || (!findingsMarkerRe.MatchString(body) && strings.Contains(body, "Review skipped:"))
		return HeadSHAFromComment(body), FindingsFromComment(body), skipped, nil
	}
	return a.previousReviewFromFile(request)
}

func (a *Activities) previousReviewFromFile(request ReviewRequest) (string, []ReviewFinding, bool, error) {
	if a.Review.Sink.Dir == "" {
		return "", nil, false, nil
	}
	name := fmt.Sprintf("%s-pr%d.json", strings.ReplaceAll(request.Repo, "/", "_"), request.PRNumber)
	if request.LabelKey != "" {
		name = fmt.Sprintf("%s-pr%d-%s.json", strings.ReplaceAll(request.Repo, "/", "_"), request.PRNumber, request.LabelKey)
	}
	raw, err := os.ReadFile(filepath.Join(a.Review.Sink.Dir, name))
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil, false, nil
		}
		return "", nil, false, err
	}
	var prev ReviewResult
	if err := json.Unmarshal(raw, &prev); err != nil {
		return "", nil, false, nil
	}
	return prev.HeadSHA, prev.Findings, prev.Skipped != "", nil
}

// commitDelta fetches prev...head and reports whether prev is an ancestor.
// Any compare failure is a clean fallback signal, not an activity error.
func (a *Activities) commitDelta(ctx context.Context, repo, prevSHA, headSHA string) (string, bool) {
	if a.Review.Sink.Type != "github" {
		// File-sink reviews have no GitHub compare API; stay on the full diff.
		return "", false
	}
	gh, err := a.github()
	if err != nil {
		return "", false
	}
	status, err := gh.CompareCommits(ctx, repo, prevSHA, headSHA)
	if err != nil || !status.Ancestor() || status.Status == "identical" {
		return "", false
	}
	diff, err := gh.CompareDiff(ctx, repo, prevSHA, headSHA)
	if err != nil {
		return "", false
	}
	return diff, true
}

func sameSHA(a, b string) bool {
	a, b = strings.ToLower(strings.TrimSpace(a)), strings.ToLower(strings.TrimSpace(b))
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if len(a) >= 7 && len(b) >= 7 {
		return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
	}
	return false
}
