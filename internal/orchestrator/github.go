package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"go.temporal.io/sdk/temporal"
)

// ReviewMarker identifies the orchestrator's single PR comment so retries and
// re-reviews update it in place instead of posting duplicates.
const ReviewMarker = "<!-- agentflow-review -->"

// SkippedMarker explicitly marks a comment posted for a skipped review so
// follow-up runs never infer completion from free text or missing markers.
const SkippedMarker = "<!-- agentflow-skipped -->"

// skippedTrailerRe matches SkippedMarker only as the dedicated trailer line
// written by formatComment right before the AgentFlow footer, so completed
// reviews quoting SkippedMarker in their summary or findings are not matched.
var skippedTrailerRe = regexp.MustCompile(`(?m)^<!-- agentflow-skipped -->\r?\n\r?\n<sub>Updated in place by AgentFlow on each new push\.</sub>\s*$`)

var headMarkerRe = regexp.MustCompile(`<!-- agentflow-head: ([0-9a-fA-F]{7,40}) -->`)

var findingsMarkerRe = regexp.MustCompile(`(?s)<!-- agentflow-findings: (.*?) -->`)

// findingLineRe matches the human-readable bullets written by formatComment:
//
//   - **warning** `file.go:12` — message
var findingLineRe = regexp.MustCompile(`(?m)^- \*\*(error|warning|info)\*\* ` + "`" + `([^` + "`" + `]+)` + "`" + ` — (.*)$`)

// GitHubError is an HTTP error from the GitHub API.
type GitHubError struct {
	Status      int
	Op          string
	Body        string
	RateLimited bool
}

func (e *GitHubError) Error() string {
	return fmt.Sprintf("github %s: HTTP %d: %.300s", e.Op, e.Status, e.Body)
}

// Permanent reports whether retrying cannot help (bad token, no access,
// missing PR, invalid payload). Rate-limit 403/429 are retryable.
func (e *GitHubError) Permanent() bool {
	if e.RateLimited {
		return false
	}
	switch e.Status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// asTemporalError wraps permanent GitHub failures as non-retryable.
func asTemporalError(err error) error {
	var ghErr *GitHubError
	if errors.As(err, &ghErr) && ghErr.Permanent() {
		return temporal.NewNonRetryableApplicationError(ghErr.Error(), "GitHubPermanentError", ghErr)
	}
	return err
}

func isGitHubRateLimited(resp *http.Response) bool {
	return resp.StatusCode == http.StatusTooManyRequests ||
		resp.Header.Get("X-RateLimit-Remaining") == "0" ||
		resp.Header.Get("Retry-After") != ""
}

// GitHubClient is a minimal REST client with ETag caching for GETs.
type GitHubClient struct {
	APIBase string
	Token   string
	Tokens  TokenProvider
	HTTP    *http.Client

	mu    sync.Mutex
	etags map[string]cachedResponse
	login string
	// RateRemaining is the last seen X-RateLimit-Remaining (-1 if unknown).
	RateRemaining int
}

// Remaining returns the last seen GitHub rate-limit remainder.
func (c *GitHubClient) Remaining() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.RateRemaining
}

type cachedResponse struct {
	etag string
	body []byte
	link string
}

func NewGitHubClient(apiBase, token string) *GitHubClient {
	if apiBase == "" {
		apiBase = "https://api.github.com"
	}
	return &GitHubClient{APIBase: strings.TrimRight(apiBase, "/"), Token: token, HTTP: http.DefaultClient, etags: map[string]cachedResponse{}, RateRemaining: -1}
}

func NewGitHubClientWithProvider(apiBase string, tokens TokenProvider) *GitHubClient {
	c := NewGitHubClient(apiBase, "")
	c.Tokens = tokens
	return c
}

func (c *GitHubClient) AppAuth() bool {
	return c.Tokens != nil && c.Tokens.AppAuth()
}

func (c *GitHubClient) bearerToken(ctx context.Context) (string, error) {
	if c.Tokens != nil {
		return c.Tokens.Token(ctx)
	}
	return c.Token, nil
}

func (c *GitHubClient) url(path string) string {
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		return path
	}
	return c.APIBase + path
}

// do sends a request; GETs use conditional requests (304s don't count
// against the rate limit). Returns body and the Link header.
func (c *GitHubClient) do(ctx context.Context, method, path, accept string, payload any, op string) ([]byte, string, error) {
	data, link, err := c.doOnce(ctx, method, path, accept, payload, op)
	if err == nil {
		return data, link, nil
	}
	var ghErr *GitHubError
	if c.Tokens != nil && c.Tokens.AppAuth() && errors.As(err, &ghErr) && ghErr.Status == http.StatusUnauthorized {
		c.Tokens.Invalidate()
		return c.doOnce(ctx, method, path, accept, payload, op)
	}
	return nil, "", err
}

func (c *GitHubClient) doOnce(ctx context.Context, method, path, accept string, payload any, op string) ([]byte, string, error) {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, "", err
		}
		body = bytes.NewReader(raw)
	}
	full := c.url(path)
	req, err := http.NewRequestWithContext(ctx, method, full, body)
	if err != nil {
		return nil, "", err
	}
	token, err := c.bearerToken(ctx)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if accept == "" {
		accept = "application/vnd.github+json"
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	cacheKey := accept + " " + full
	var cached cachedResponse
	var haveCached bool
	if method == http.MethodGet {
		c.mu.Lock()
		cached, haveCached = c.etags[cacheKey]
		c.mu.Unlock()
		if haveCached {
			req.Header.Set("If-None-Match", cached.etag)
		}
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if remaining := resp.Header.Get("X-RateLimit-Remaining"); remaining != "" {
		var n int
		if _, err := fmt.Sscanf(remaining, "%d", &n); err == nil {
			c.mu.Lock()
			c.RateRemaining = n
			c.mu.Unlock()
		}
	}
	if resp.StatusCode == http.StatusNotModified && haveCached {
		return cached.body, cached.link, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode >= 300 {
		rateLimited := isGitHubRateLimited(resp)
		return nil, "", &GitHubError{Status: resp.StatusCode, Op: op, Body: string(data), RateLimited: rateLimited}
	}
	link := resp.Header.Get("Link")
	if method == http.MethodGet {
		if etag := resp.Header.Get("ETag"); etag != "" {
			c.mu.Lock()
			c.etags[cacheKey] = cachedResponse{etag: etag, body: data, link: link}
			c.mu.Unlock()
		}
	}
	return data, link, nil
}

var nextLinkRe = regexp.MustCompile(`<([^>]+)>;\s*rel="next"`)

// getAll follows Link rel="next" pagination and decodes each page into T.
func getAll[T any](ctx context.Context, c *GitHubClient, path, op string) ([]T, error) {
	var all []T
	next := path
	for page := 0; next != "" && page < 50; page++ {
		data, link, err := c.do(ctx, http.MethodGet, next, "", nil, op)
		if err != nil {
			return nil, err
		}
		var items []T
		if err := json.Unmarshal(data, &items); err != nil {
			return nil, fmt.Errorf("github %s: decoding page: %w", op, err)
		}
		all = append(all, items...)
		next = ""
		if m := nextLinkRe.FindStringSubmatch(link); m != nil {
			next = m[1]
		}
	}
	return all, nil
}

type installationReposPage struct {
	Repositories []ghRepo `json:"repositories"`
}

// listVisibleRepos lists repositories for the current credentials.
// GitHub App installation tokens use /installation/repositories; PATs use /user/repos.
func listVisibleRepos(ctx context.Context, c *GitHubClient) ([]ghRepo, error) {
	if c.AppAuth() {
		return getInstallationRepos(ctx, c)
	}
	return getAll[ghRepo](ctx, c, "/user/repos?affiliation=owner,collaborator,organization_member&per_page=100&sort=full_name", "list repos")
}

func getInstallationRepos(ctx context.Context, c *GitHubClient) ([]ghRepo, error) {
	var all []ghRepo
	next := "/installation/repositories?per_page=100"
	for page := 0; next != "" && page < 50; page++ {
		data, link, err := c.do(ctx, http.MethodGet, next, "", nil, "list installation repos")
		if err != nil {
			return nil, err
		}
		var pageBody installationReposPage
		if err := json.Unmarshal(data, &pageBody); err != nil {
			return nil, fmt.Errorf("github list installation repos: decoding page: %w", err)
		}
		all = append(all, pageBody.Repositories...)
		next = ""
		if m := nextLinkRe.FindStringSubmatch(link); m != nil {
			next = m[1]
		}
	}
	return all, nil
}

type issueComment struct {
	ID      int64  `json:"id"`
	Body    string `json:"body"`
	HTMLURL string `json:"html_url"`
	User    struct {
		Login string `json:"login"`
	} `json:"user"`
}

func (c *GitHubClient) authenticatedLogin(ctx context.Context) (string, error) {
	c.mu.Lock()
	if c.login != "" {
		login := c.login
		c.mu.Unlock()
		return login, nil
	}
	c.mu.Unlock()
	if c.Tokens != nil {
		login, err := c.Tokens.CommentAuthor(ctx)
		if err != nil {
			return "", err
		}
		if login != "" {
			c.mu.Lock()
			c.login = login
			c.mu.Unlock()
			return login, nil
		}
	}
	data, _, err := c.do(ctx, http.MethodGet, "/user", "", nil, "get authenticated user")
	if err != nil {
		return "", err
	}
	var user struct {
		Login string `json:"login"`
	}
	if err := json.Unmarshal(data, &user); err != nil {
		return "", fmt.Errorf("github get authenticated user: decoding: %w", err)
	}
	if user.Login == "" {
		return "", fmt.Errorf("github get authenticated user: empty login")
	}
	c.mu.Lock()
	c.login = user.Login
	c.mu.Unlock()
	return user.Login, nil
}

// GetPull fetches one pull request. The state is "open" or "closed".
func (c *GitHubClient) GetPull(ctx context.Context, repo string, pr int) (PRInfo, string, error) {
	data, _, err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d", repo, pr), "", nil, "get pull")
	if err != nil {
		return PRInfo{}, "", err
	}
	var detail ghPull
	if err := json.Unmarshal(data, &detail); err != nil {
		return PRInfo{}, "", fmt.Errorf("github get pull: decoding: %w", err)
	}
	labels := make([]string, 0, len(detail.Labels))
	for _, label := range detail.Labels {
		labels = append(labels, label.Name)
	}
	var state struct {
		State string `json:"state"`
	}
	_ = json.Unmarshal(data, &state)
	info := PRInfo{Repo: repo, PRNumber: detail.Number, Title: detail.Title, HeadSHA: detail.Head.SHA, Draft: detail.Draft, Labels: labels}
	if info.PRNumber == 0 {
		info.PRNumber = pr
	}
	return info, state.State, nil
}

// FindReviewComment returns the comment carrying marker on a PR, if any.
// Only comments authored by the authenticated token user are trusted, so a
// third party cannot plant a marker that skips reviews or hijacks PATCH.
// Markers end in " -->", so the default marker never matches a keyed one.
func (c *GitHubClient) FindReviewComment(ctx context.Context, repo string, pr int, marker string) (*issueComment, error) {
	login, err := c.authenticatedLogin(ctx)
	if err != nil {
		return nil, err
	}
	comments, err := getAll[issueComment](ctx, c, fmt.Sprintf("/repos/%s/issues/%d/comments?per_page=100", repo, pr), "list comments")
	if err != nil {
		return nil, err
	}
	for i := range comments {
		if strings.EqualFold(comments[i].User.Login, login) && strings.Contains(comments[i].Body, marker) {
			return &comments[i], nil
		}
	}
	return nil, nil
}

// UpsertReviewComment updates our marker comment (PATCH) or creates it
// (POST). Returns the comment URL and whether it was created.
func (c *GitHubClient) UpsertReviewComment(ctx context.Context, repo string, pr int, marker, body string) (string, bool, error) {
	existing, err := c.FindReviewComment(ctx, repo, pr, marker)
	if err != nil {
		return "", false, err
	}
	payload := map[string]string{"body": body}
	var data []byte
	created := existing == nil
	if existing != nil {
		data, _, err = c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/comments/%d", repo, existing.ID), "", payload, "update comment")
	} else {
		data, _, err = c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/comments", repo, pr), "", payload, "create comment")
	}
	if err != nil {
		return "", false, err
	}
	var out issueComment
	_ = json.Unmarshal(data, &out)
	return out.HTMLURL, created, nil
}

// HeadSHAFromComment extracts the reviewed head SHA from a marker comment.
func HeadSHAFromComment(body string) string {
	if m := headMarkerRe.FindStringSubmatch(body); m != nil {
		return m[1]
	}
	return ""
}

// FindingsFromComment extracts the previous review findings from a marker
// comment. It prefers the machine-readable agentflow-findings marker and
// falls back to the human-readable bullets for comments posted before that
// marker existed.
func FindingsFromComment(body string) []ReviewFinding {
	if m := findingsMarkerRe.FindStringSubmatch(body); m != nil {
		var findings []ReviewFinding
		if err := json.Unmarshal([]byte(m[1]), &findings); err == nil {
			if findings == nil {
				return []ReviewFinding{}
			}
			return findings
		}
	}
	return parseFindingBullets(body)
}

func parseFindingBullets(body string) []ReviewFinding {
	matches := findingLineRe.FindAllStringSubmatch(body, -1)
	out := make([]ReviewFinding, 0, len(matches))
	for _, m := range matches {
		finding := ReviewFinding{Severity: m[1], Message: strings.TrimSpace(m[3])}
		location := m[2]
		if i := strings.LastIndex(location, ":"); i > 0 {
			if line, err := strconv.Atoi(location[i+1:]); err == nil && line >= 0 {
				finding.File = location[:i]
				finding.Line = line
				out = append(out, finding)
				continue
			}
		}
		finding.File = location
		out = append(out, finding)
	}
	return out
}

// CompareStatus is the GitHub compare API status for base...head.
type CompareStatus struct {
	Status   string `json:"status"` // ahead, behind, diverged, identical
	AheadBy  int    `json:"ahead_by"`
	BehindBy int    `json:"behind_by"`
}

// Ancestor reports whether base is an ancestor of head (fast-forward).
func (s CompareStatus) Ancestor() bool {
	return s.Status == "ahead" || s.Status == "identical"
}

func comparePath(repo, base, head string) string {
	return fmt.Sprintf("/repos/%s/compare/%s...%s", repo, url.PathEscape(base), url.PathEscape(head))
}

// CompareCommits returns the compare status of base...head.
func (c *GitHubClient) CompareCommits(ctx context.Context, repo, base, head string) (CompareStatus, error) {
	data, _, err := c.do(ctx, http.MethodGet, comparePath(repo, base, head), "application/vnd.github+json", nil, "compare commits")
	if err != nil {
		return CompareStatus{}, err
	}
	var status CompareStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return CompareStatus{}, fmt.Errorf("github compare commits: decoding: %w", err)
	}
	return status, nil
}

// CompareDiff returns the unified diff of base...head.
func (c *GitHubClient) CompareDiff(ctx context.Context, repo, base, head string) (string, error) {
	data, _, err := c.do(ctx, http.MethodGet, comparePath(repo, base, head), "application/vnd.github.diff", nil, "compare diff")
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// PullReview is one GitHub pull request review.
type PullReview struct {
	ID       int64  `json:"id"`
	Body     string `json:"body"`
	State    string `json:"state"`
	CommitID string `json:"commit_id"`
	User     struct {
		Login string `json:"login"`
	} `json:"user"`
}

// ListPRReviews returns every review on a pull request.
func (c *GitHubClient) ListPRReviews(ctx context.Context, repo string, pr int) ([]PullReview, error) {
	return getAll[PullReview](ctx, c, fmt.Sprintf("/repos/%s/pulls/%d/reviews?per_page=100", repo, pr), "list reviews")
}

// SubmitPRApproval posts an APPROVE review for commit_id headSHA.
func (c *GitHubClient) SubmitPRApproval(ctx context.Context, repo string, pr int, headSHA, body string) error {
	payload := map[string]string{
		"commit_id": headSHA,
		"event":     "APPROVE",
		"body":      body,
	}
	_, _, err := c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/pulls/%d/reviews", repo, pr), "", payload, "submit approval")
	return err
}

// DismissPRReview dismisses a pull request review. GitHub requires a message.
func (c *GitHubClient) DismissPRReview(ctx context.Context, repo string, pr int, reviewID int64, message string) error {
	payload := map[string]string{"message": message}
	_, _, err := c.do(ctx, http.MethodPut, fmt.Sprintf("/repos/%s/pulls/%d/reviews/%d/dismissals", repo, pr, reviewID), "", payload, "dismiss review")
	return err
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

// formatApprovalBody is the APPROVE review body, including the per-label
// marker so later runs can find AgentFlow's own approvals.
func formatApprovalBody(result ReviewResult) string {
	var b strings.Builder
	b.WriteString(ApprovalMarkerFor(result.LabelKey) + "\n")
	if result.HeadSHA != "" {
		fmt.Fprintf(&b, "<!-- agentflow-head: %s -->\n", result.HeadSHA)
	}
	if result.Model != "" {
		fmt.Fprintf(&b, "<!-- agentflow-model: %s -->\n", result.Model)
	}
	short := shortSHA(result.HeadSHA)
	switch {
	case result.Model != "" && result.Label != "":
		fmt.Fprintf(&b, "AgentFlow approved commit `%s` (`%s`, label `%s`).", short, result.Model, result.Label)
	case result.Model != "":
		fmt.Fprintf(&b, "AgentFlow approved commit `%s` (`%s`).", short, result.Model)
	case short != "":
		fmt.Fprintf(&b, "AgentFlow approved commit `%s`.", short)
	default:
		b.WriteString("AgentFlow approved this pull request.")
	}
	return b.String()
}

func isAgentFlowApproval(review PullReview, labelKey, login string) bool {
	return strings.EqualFold(review.State, "APPROVED") &&
		login != "" && strings.EqualFold(review.User.Login, login) &&
		strings.Contains(review.Body, ApprovalMarkerFor(labelKey))
}

func formatComment(result ReviewResult) string {
	var b strings.Builder
	b.WriteString(MarkerFor(result.LabelKey) + "\n")
	if result.HeadSHA != "" {
		fmt.Fprintf(&b, "<!-- agentflow-head: %s -->\n", result.HeadSHA)
	}
	if result.Model != "" {
		fmt.Fprintf(&b, "<!-- agentflow-model: %s -->\n", result.Model)
		fmt.Fprintf(&b, "## Agent code review (`%s`)\n\n", result.Model)
		if result.Label != "" {
			fmt.Fprintf(&b, "Model `%s`, requested by label `%s`.\n\n", result.Model, result.Label)
		} else {
			fmt.Fprintf(&b, "Model `%s`.\n\n", result.Model)
		}
	} else {
		b.WriteString("## Agent code review\n\n")
	}
	if result.HeadSHA != "" {
		fmt.Fprintf(&b, "Reviewed commit `%s`.\n\n", shortSHA(result.HeadSHA))
	}
	b.WriteString(result.Summary)
	b.WriteString("\n")
	for _, finding := range result.Findings {
		location := finding.File
		if finding.Line > 0 {
			location = fmt.Sprintf("%s:%d", finding.File, finding.Line)
		}
		fmt.Fprintf(&b, "\n- **%s** `%s` — %s", finding.Severity, location, finding.Message)
	}
	if len(result.Findings) == 0 && result.Skipped == "" {
		b.WriteString("\nNo findings.")
	}
	if result.Skipped != "" {
		b.WriteString("\n" + SkippedMarker)
	} else {
		findings := result.Findings
		if findings == nil {
			findings = []ReviewFinding{}
		}
		if raw, err := json.Marshal(findings); err == nil {
			// Keep the HTML comment intact if a message contains "--".
			encoded := strings.ReplaceAll(string(raw), "--", `\u002d\u002d`)
			fmt.Fprintf(&b, "\n<!-- agentflow-findings: %s -->", encoded)
		}
	}
	b.WriteString("\n\n<sub>Updated in place by AgentFlow on each new push.</sub>\n")
	return b.String()
}
