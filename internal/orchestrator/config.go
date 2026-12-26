package orchestrator

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"go.temporal.io/sdk/worker"
)

type TemporalConfig struct {
	HostPort  string `json:"hostPort"`
	Namespace string `json:"namespace"`
	TaskQueue string `json:"taskQueue"`
}

type WebhookConfig struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

type SinkConfig struct {
	// Type is "file" (write JSON under Dir) or "github" (post a PR comment).
	Type string `json:"type"`
	Dir  string `json:"dir,omitempty"`
	// APIBase defaults to https://api.github.com; credentials come from
	// GitHub App env vars or the GITHUB_TOKEN PAT at runtime.
	APIBase string `json:"apiBase,omitempty"`
}

type ReviewConfig struct {
	// ReviewerCommand receives {"repo","prNumber","title","diff"} JSON on
	// stdin and must print a ReviewResult-shaped JSON object ({"summary",
	// "findings"}) on stdout. Swap the bundled mock for the headless Cursor
	// CLI (or any agent) in production.
	ReviewerCommand []string `json:"reviewerCommand"`
	// ReviewerBackend selects the backend environment/telemetry/cooldown profile
	// ("cursor" or "antigravity"). Empty defaults to "cursor". Individual label
	// rules may override this.
	ReviewerBackend string `json:"reviewerBackend,omitempty"`
	// MaxDiffBytes caps the unified diff in bytes. An explicit JSON value
	// replaces DefaultMaxDiffBytes. No environment variable overrides it.
	MaxDiffBytes int        `json:"maxDiffBytes"`
	Sink         SinkConfig `json:"sink"`
	// ReviewerTimeout bounds one reviewer subprocess run (Go duration, default
	// "12m"). LoadConfig always fills it in and the orchestrator passes it to
	// the reviewer as CURSOR_REVIEW_TIMEOUT, overriding the pod environment.
	ReviewerTimeout string `json:"reviewerTimeout,omitempty"`
	// ActivityTimeout is the RunReviewAgent activity StartToClose (Go
	// duration, default "15m"). It must exceed ReviewerTimeout so the
	// reviewer's own timeout fires first and the activity can report it.
	ActivityTimeout string `json:"activityTimeout,omitempty"`
	// Labels gate reviews: only PRs with one of these labels are reviewed,
	// once per (head SHA, model) per label. Default: agentic-review-default
	// (default model) and agentic-review-claude (DefaultClaudeModel).
	// A label may set reviewerCommand and reviewerBackend to override the defaults.
	Labels []LabelRule `json:"labels,omitempty"`
	// DefaultModel is the model for rules without one; empty falls back to
	// $CURSOR_REVIEW_MODEL, then grok-4.7.
	DefaultModel string `json:"defaultModel,omitempty"`
	// ApproveOnClean, when true, submits a GitHub APPROVE review after a
	// clean agent review (no warnings/errors, not skipped). Default false
	// keeps comment-only behavior. Individual labels may override this.
	ApproveOnClean bool `json:"approveOnClean,omitempty"`
}

const (
	// DefaultMaxDiffBytes applies when review.maxDiffBytes is omitted.
	// FetchDiff reads at most one extra byte so a longer body is skipped
	// instead of reviewed as a truncated diff. 500000 leaves headroom over a
	// ~409KB pull diff and still skips anything larger.
	DefaultMaxDiffBytes    = 500_000
	DefaultReviewerTimeout = 12 * time.Minute
	DefaultActivityTimeout = 15 * time.Minute
	// minTimeoutMargin is how much longer the activity must be than the
	// reviewer subprocess (startup, diff I/O, process teardown).
	minTimeoutMargin = time.Minute
)

// Timeouts returns the parsed reviewer and activity timeouts with defaults.
func (r ReviewConfig) Timeouts() (reviewer, activity time.Duration, err error) {
	reviewer, activity = DefaultReviewerTimeout, DefaultActivityTimeout
	if r.ReviewerTimeout != "" {
		if reviewer, err = time.ParseDuration(r.ReviewerTimeout); err != nil || reviewer <= 0 {
			return 0, 0, fmt.Errorf("review.reviewerTimeout %q must be a positive Go duration", r.ReviewerTimeout)
		}
	}
	if r.ActivityTimeout != "" {
		if activity, err = time.ParseDuration(r.ActivityTimeout); err != nil || activity <= 0 {
			return 0, 0, fmt.Errorf("review.activityTimeout %q must be a positive Go duration", r.ActivityTimeout)
		}
	}
	if activity < reviewer+minTimeoutMargin {
		return 0, 0, fmt.Errorf("review.activityTimeout (%s) must be at least %s longer than review.reviewerTimeout (%s)",
			activity, minTimeoutMargin, reviewer)
	}
	return reviewer, activity, nil
}

// WorkerConfig caps how much work this worker runs at once. Reviews beyond
// the cap stay queued in Temporal (activity tasks wait on the task queue; the
// RunReviewAgent StartToClose clock only starts once a slot picks them up).
type WorkerConfig struct {
	// MaxConcurrentActivities bounds concurrently executing activities
	// (FetchDiff, RunReviewAgent, PostReview, poller activities). Default 2.
	MaxConcurrentActivities int `json:"maxConcurrentActivities"`
	// MaxConcurrentWorkflowTasks bounds concurrent workflow tasks; 0 keeps the
	// SDK default. Workflow tasks are cheap, so this rarely needs changing.
	MaxConcurrentWorkflowTasks int `json:"maxConcurrentWorkflowTasks"`
}

// TracingConfig is optional. Export stays off unless an OTLP endpoint is set
// via tracing.otlpEndpoint or OTEL_EXPORTER_OTLP_ENDPOINT. Missing/empty is
// a no-op (backward compatible).
type TracingConfig struct {
	Enabled      bool   `json:"enabled,omitempty"`
	OTLPEndpoint string `json:"otlpEndpoint,omitempty"`
	Protocol     string `json:"protocol,omitempty"` // http/protobuf (default) or grpc
	Environment  string `json:"environment,omitempty"`
	RunKind      string `json:"runKind,omitempty"` // prod|eval
}

type Config struct {
	Temporal TemporalConfig `json:"temporal"`
	Webhook  WebhookConfig  `json:"webhook"`
	Review   ReviewConfig   `json:"review"`
	Worker   WorkerConfig   `json:"worker"`
	Poller   PollerConfig   `json:"poller"`
	Tracing  TracingConfig  `json:"tracing"`
}

func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read config file %s: %w", path, err)
	}
	cfg := &Config{
		Temporal: TemporalConfig{HostPort: "127.0.0.1:7233", Namespace: "default", TaskQueue: "code-review"},
		Webhook:  WebhookConfig{Host: "127.0.0.1", Port: 4819},
		Review:   ReviewConfig{MaxDiffBytes: DefaultMaxDiffBytes, Sink: SinkConfig{Type: "file", Dir: "./reviews"}},
		Worker:   WorkerConfig{MaxConcurrentActivities: DefaultMaxConcurrentActivities},
		Poller:   PollerConfig{ScheduleID: "pr-poller", Interval: "15m", Owner: "hash167", IncludeDrafts: true, UsageLimitCooldown: "1h"},
	}
	if err := json.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("invalid JSON in %s: %w", path, err)
	}
	if len(cfg.Review.ReviewerCommand) == 0 {
		return nil, fmt.Errorf("review.reviewerCommand must be set")
	}
	if cfg.Review.ReviewerBackend, err = normalizeReviewerBackend(cfg.Review.ReviewerBackend); err != nil {
		return nil, fmt.Errorf("review.reviewerBackend: %w", err)
	}
	if cfg.Review.MaxDiffBytes <= 0 {
		return nil, fmt.Errorf("review.maxDiffBytes must be > 0, got %d", cfg.Review.MaxDiffBytes)
	}
	switch cfg.Review.Sink.Type {
	case "file":
		if cfg.Review.Sink.Dir == "" {
			return nil, fmt.Errorf("review.sink.dir must be set for the file sink")
		}
	case "github":
	default:
		return nil, fmt.Errorf("review.sink.type must be \"file\" or \"github\", got %q", cfg.Review.Sink.Type)
	}
	reviewerTimeout, activityTimeout, err := cfg.Review.Timeouts()
	if err != nil {
		return nil, err
	}
	// Normalize so the effective values are always explicit: the reviewer
	// subprocess always gets CURSOR_REVIEW_TIMEOUT from config, never a stale
	// pod env value that could exceed the activity timeout.
	cfg.Review.ReviewerTimeout = reviewerTimeout.String()
	cfg.Review.ActivityTimeout = activityTimeout.String()
	if cfg.Review.Labels == nil {
		cfg.Review.Labels = DefaultLabelRules()
	}
	if cfg.Review.Labels, err = resolveLabelRules(cfg.Review.Labels, cfg.Review.DefaultModel); err != nil {
		return nil, err
	}
	if cfg.Worker.MaxConcurrentActivities < 0 || cfg.Worker.MaxConcurrentWorkflowTasks < 0 {
		return nil, fmt.Errorf("worker.maxConcurrentActivities and worker.maxConcurrentWorkflowTasks must be >= 0")
	}
	if cfg.Worker.MaxConcurrentActivities == 0 {
		cfg.Worker.MaxConcurrentActivities = DefaultMaxConcurrentActivities
	}
	if cfg.Poller.UsageLimitCooldown == "" {
		cfg.Poller.UsageLimitCooldown = "1h"
	}
	if _, err := cfg.Poller.UsageLimitCooldownDuration(); err != nil {
		return nil, err
	}
	if cfg.Poller.Enabled {
		if _, err := cfg.Poller.IntervalDuration(); err != nil {
			return nil, err
		}
		if cfg.Poller.Owner == "" {
			return nil, fmt.Errorf("poller.owner must be set when the poller is enabled")
		}
	}
	return cfg, nil
}

const DefaultMaxConcurrentActivities = 2

// WorkerOptions turns the worker config into Temporal worker options.
func WorkerOptions(cfg WorkerConfig) worker.Options {
	opts := worker.Options{
		MaxConcurrentActivityExecutionSize:     cfg.MaxConcurrentActivities,
		MaxConcurrentWorkflowTaskExecutionSize: cfg.MaxConcurrentWorkflowTasks,
	}
	if opts.MaxConcurrentActivityExecutionSize <= 0 {
		opts.MaxConcurrentActivityExecutionSize = DefaultMaxConcurrentActivities
	}
	return opts
}
