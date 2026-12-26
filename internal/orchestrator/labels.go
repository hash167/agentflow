package orchestrator

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"

	"agent-gateway/internal/telemetry"
)

// LabelRule opts a PR into review: PRs carrying Label are reviewed with
// Model. Key names the review in workflow IDs ("review:<repo>#<n>:<key>"),
// comment markers and file names, so two labels on one PR never coalesce.
type LabelRule struct {
	Label string `json:"label"`
	Key   string `json:"key"`
	// Model is the Cursor CLI model id. Empty means the default model:
	// review.defaultModel, else $CURSOR_REVIEW_MODEL, else grok-4.7.
	// $CURSOR_REVIEW_MODEL_<KEY> (e.g. CURSOR_REVIEW_MODEL_CLAUDE) overrides it.
	Model string `json:"model,omitempty"`
	// ApproveOnClean overrides review.approveOnClean for this label when set.
	// Nil means inherit the global setting.
	ApproveOnClean *bool `json:"approveOnClean,omitempty"`
	// ReviewerCommand, when set, overrides review.reviewerCommand for this
	// label so one deployment can route different labels to different
	// reviewer binaries (for example Cursor vs Antigravity).
	ReviewerCommand []string `json:"reviewerCommand,omitempty"`
	// ReviewerBackend, when set, overrides review.reviewerBackend for this
	// label ("cursor" or "antigravity"). Empty inherits review.reviewerBackend
	// (which defaults to "cursor").
	ReviewerBackend string `json:"reviewerBackend,omitempty"`
}

const (
	LabelDefault = "agentic-review-default"
	LabelClaude  = "agentic-review-claude"
	// DefaultReviewModel matches the cursor-reviewer default.
	DefaultReviewModel = "grok-4.7"
	// DefaultClaudeModel is the most capable Claude in Cursor CLI
	// 2026.10.22 that is ZDR-compatible: Opus 5.5 at the high effort Cursor
	// recommends (adaptive thinking is always on for Opus 5.5).
	DefaultClaudeModel = "claude-opus-5-5-high"
)

// DefaultLabelRules is used when review.labels is not set.
func DefaultLabelRules() []LabelRule {
	return []LabelRule{
		{Label: LabelDefault, Key: "default"},
		{Label: LabelClaude, Key: "claude", Model: DefaultClaudeModel},
	}
}

var labelKeyRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,30}$`)

func normalizeReviewerBackend(raw string) (string, error) {
	b := strings.ToLower(strings.TrimSpace(raw))
	switch b {
	case "", telemetry.ProviderCursor, telemetry.ProviderAntigravity:
		return b, nil
	default:
		return "", fmt.Errorf("reviewerBackend must be %q or %q, got %q", telemetry.ProviderCursor, telemetry.ProviderAntigravity, raw)
	}
}

// resolveLabelRules validates rules and fills in models (env overrides,
// then the default model) so every rule has a concrete model id.
func resolveLabelRules(rules []LabelRule, defaultModel string) ([]LabelRule, error) {
	if defaultModel == "" {
		defaultModel = os.Getenv("CURSOR_REVIEW_MODEL")
	}
	if defaultModel == "" {
		defaultModel = DefaultReviewModel
	}
	seenKey, seenLabel := map[string]bool{}, map[string]bool{}
	out := make([]LabelRule, 0, len(rules))
	for _, r := range rules {
		r.Label = strings.TrimSpace(r.Label)
		r.Key = strings.ToLower(strings.TrimSpace(r.Key))
		if r.Label == "" || !labelKeyRe.MatchString(r.Key) {
			return nil, fmt.Errorf("review.labels: each rule needs a label and a key matching %s, got %+v", labelKeyRe, r)
		}
		if seenKey[r.Key] || seenLabel[strings.ToLower(r.Label)] {
			return nil, fmt.Errorf("review.labels: duplicate label or key in %+v", r)
		}
		seenKey[r.Key], seenLabel[strings.ToLower(r.Label)] = true, true
		envName := "CURSOR_REVIEW_MODEL_" + strings.ToUpper(strings.ReplaceAll(r.Key, "-", "_"))
		if v := strings.TrimSpace(os.Getenv(envName)); v != "" {
			r.Model = v
		}
		if cmd := trimCommand(r.ReviewerCommand); len(r.ReviewerCommand) > 0 && len(cmd) == 0 {
			return nil, fmt.Errorf("review.labels: reviewerCommand for key %q must name a binary", r.Key)
		} else {
			r.ReviewerCommand = cmd
		}
		backend, err := normalizeReviewerBackend(r.ReviewerBackend)
		if err != nil {
			return nil, fmt.Errorf("review.labels: key %q: %w", r.Key, err)
		}
		r.ReviewerBackend = backend
		if r.Model == "" {
			r.Model = defaultModel
		}
		out = append(out, r)
	}
	return out, nil
}

// MatchLabels returns the rules whose label is on the PR (case-insensitive,
// GitHub label names are case-insensitive), in rule order.
func MatchLabels(rules []LabelRule, labels []string) []LabelRule {
	var out []LabelRule
	for _, r := range rules {
		for _, l := range labels {
			if strings.EqualFold(strings.TrimSpace(l), r.Label) {
				out = append(out, r)
				break
			}
		}
	}
	return out
}

// ReviewWorkflowID is the per-PR, per-label workflow ID.
func ReviewWorkflowID(repo string, prNumber int, key string) string {
	return "review:" + repo + "#" + strconv.Itoa(prNumber) + ":" + key
}

// MarkerFor is the comment marker for a label key. The default label keeps
// the original marker so a PR's existing AgentFlow comment is updated in
// place once it is labelled; other keys get their own comment.
func MarkerFor(key string) string {
	if key == "" || key == "default" {
		return ReviewMarker
	}
	return "<!-- agentflow-review:" + key + " -->"
}

// ApprovalMarker is the hidden marker on AgentFlow APPROVE reviews for the
// default label. Other keys use ApprovalMarkerFor so one label never
// dismisses another label's approval.
const ApprovalMarker = "<!-- agentflow-approval -->"

// ApprovalMarkerFor is the approval-review marker for a label key.
func ApprovalMarkerFor(key string) string {
	if key == "" || key == "default" {
		return ApprovalMarker
	}
	return "<!-- agentflow-approval:" + key + " -->"
}

// EffectiveApproveOnClean reports whether this rule should submit GitHub
// approvals: the per-label override when set, otherwise the global setting.
func (r LabelRule) EffectiveApproveOnClean(global bool) bool {
	if r.ApproveOnClean != nil {
		return *r.ApproveOnClean
	}
	return global
}

// EffectiveApproveOnClean returns the approve-on-clean setting for a label
// key. Unknown or empty keys inherit the global review.approveOnClean value.
func (c ReviewConfig) EffectiveApproveOnClean(labelKey string) bool {
	for _, r := range c.Labels {
		if r.Key == labelKey {
			return r.EffectiveApproveOnClean(c.ApproveOnClean)
		}
	}
	return c.ApproveOnClean
}

func trimCommand(cmd []string) []string {
	if len(cmd) == 0 {
		return nil
	}
	bin := strings.TrimSpace(cmd[0])
	if bin == "" {
		return nil
	}
	out := make([]string, len(cmd))
	out[0] = bin
	copy(out[1:], cmd[1:])
	return out
}

// ReviewerCommandFor returns the reviewer argv for a label key. A non-empty
// LabelRule.ReviewerCommand wins; otherwise review.reviewerCommand is used.
func (c ReviewConfig) ReviewerCommandFor(labelKey string) []string {
	for _, r := range c.Labels {
		if r.Key == labelKey && len(r.ReviewerCommand) > 0 {
			return r.ReviewerCommand
		}
	}
	return c.ReviewerCommand
}

// ReviewerBackendFor returns the configured backend profile ("cursor" or
// "antigravity") for a label key from explicit config.
func (c ReviewConfig) ReviewerBackendFor(labelKey string) string {
	for _, r := range c.Labels {
		if r.Key == labelKey {
			if b := strings.ToLower(strings.TrimSpace(r.ReviewerBackend)); b != "" {
				return b
			}
			break
		}
	}
	if b := strings.ToLower(strings.TrimSpace(c.ReviewerBackend)); b != "" {
		return b
	}
	return telemetry.ProviderCursor
}

var modelMarkerRe = regexp.MustCompile(`<!-- agentflow-model: ([^ ]+) -->`)

// ModelFromComment extracts the model recorded in a marker comment.
func ModelFromComment(body string) string {
	if m := modelMarkerRe.FindStringSubmatch(body); m != nil {
		return m[1]
	}
	return ""
}
