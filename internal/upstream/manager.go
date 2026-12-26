// Package upstream manages MCP client connections to the configured upstream
// servers and exposes an aggregated, cached view of their tools.
package upstream

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"agent-gateway/internal/config"
)

const (
	toolCacheTTL      = 15 * time.Second
	toolErrorCacheTTL = 3 * time.Second
)

// Tool is one upstream tool as seen by the gateway (pre-namespacing).
type Tool struct {
	Upstream    string
	Name        string
	Description string
	InputSchema any
}

type Status struct {
	Name      string `json:"name"`
	Connected bool   `json:"connected"`
	Error     string `json:"error,omitempty"`
}

type state struct {
	config         config.Upstream
	session        *mcp.ClientSession
	err            string
	tools          []Tool
	toolsFetched   time.Time
	toolsFailed    bool
	fetchSeq       uint64
	successGen     uint64
	lastSuccessSeq uint64
	lastFailSeq    uint64
	listTools      func(ctx context.Context) ([]Tool, error)
}

type Manager struct {
	mu        sync.Mutex
	upstreams map[string]*state
	order     []string
}

func NewManager(upstreams []config.Upstream) *Manager {
	m := &Manager{upstreams: map[string]*state{}}
	for _, u := range upstreams {
		m.upstreams[u.Name] = &state{config: u}
		m.order = append(m.order, u.Name)
	}
	return m
}

type headerTransport struct {
	headers map[string]string
	base    http.RoundTripper
}

func (t *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for name, value := range t.headers {
		clone.Header.Set(name, value)
	}
	return t.base.RoundTrip(clone)
}

func connect(ctx context.Context, cfg config.Upstream) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "agent-gateway", Version: "0.1.0"}, nil)

	var transport mcp.Transport
	if cfg.Transport.Type == "stdio" {
		cmd := exec.Command(cfg.Transport.Command, cfg.Transport.Args...)
		cmd.Env = os.Environ()
		for name, value := range cfg.Transport.Env {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
		cmd.Stderr = os.Stderr
		transport = &mcp.CommandTransport{Command: cmd}
	} else {
		httpClient := http.DefaultClient
		if len(cfg.Transport.Headers) > 0 {
			httpClient = &http.Client{
				Transport: &headerTransport{headers: cfg.Transport.Headers, base: http.DefaultTransport},
			}
		}
		transport = &mcp.StreamableClientTransport{
			Endpoint:   cfg.Transport.URL,
			HTTPClient: httpClient,
		}
	}

	return client.Connect(ctx, transport, nil)
}

// Start connects every upstream; a failing upstream is recorded but does not
// stop the gateway.
func (m *Manager) Start(ctx context.Context) {
	var wg sync.WaitGroup
	for _, name := range m.order {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			s := m.upstreams[name]
			connectCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			session, err := connect(connectCtx, s.config)
			m.mu.Lock()
			defer m.mu.Unlock()
			if err != nil {
				s.err = err.Error()
				log.Printf("[upstream] FAILED to connect %s: %v", name, err)
				return
			}
			s.session = session
			s.err = ""
			log.Printf("[upstream] connected: %s", name)
		}(name)
	}
	wg.Wait()
}

func (m *Manager) Status() []Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	statuses := make([]Status, 0, len(m.order))
	for _, name := range m.order {
		s := m.upstreams[name]
		statuses = append(statuses, Status{Name: name, Connected: s.session != nil, Error: s.err})
	}
	return statuses
}

// Tools returns the aggregated tool list across all connected upstreams,
// cached per upstream so one failing upstream neither invalidates healthy
// upstreams' caches nor stalls every request for the full list timeout.
func (m *Manager) Tools(ctx context.Context) []Tool {
	type fetchTarget struct {
		name            string
		state           *state
		seq             uint64
		startSuccessGen uint64
		fetch           func(ctx context.Context) ([]Tool, error)
	}

	now := time.Now()
	tools := []Tool{}
	var toFetch []fetchTarget

	m.mu.Lock()
	for _, name := range m.order {
		s := m.upstreams[name]
		if s.session == nil && s.listTools == nil {
			continue
		}
		if !s.toolsFailed && s.tools != nil && now.Sub(s.toolsFetched) < toolCacheTTL {
			tools = append(tools, s.tools...)
			continue
		}
		if s.toolsFailed && now.Sub(s.toolsFetched) < toolErrorCacheTTL {
			if s.tools != nil {
				tools = append(tools, s.tools...)
			}
			continue
		}
		fetchFn := s.listTools
		if fetchFn == nil {
			session := s.session
			upstreamName := name
			fetchFn = func(listCtx context.Context) ([]Tool, error) {
				result, err := session.ListTools(listCtx, nil)
				if err != nil {
					return nil, err
				}
				listed := make([]Tool, 0, len(result.Tools))
				for _, tool := range result.Tools {
					listed = append(listed, Tool{
						Upstream:    upstreamName,
						Name:        tool.Name,
						Description: tool.Description,
						InputSchema: tool.InputSchema,
					})
				}
				return listed, nil
			}
		}
		s.fetchSeq++
		toFetch = append(toFetch, fetchTarget{
			name:            name,
			state:           s,
			seq:             s.fetchSeq,
			startSuccessGen: s.successGen,
			fetch:           fetchFn,
		})
	}
	m.mu.Unlock()

	if len(toFetch) > 0 {
		var (
			wg      sync.WaitGroup
			toolsMu sync.Mutex
		)
		for _, target := range toFetch {
			wg.Add(1)
			go func(target fetchTarget) {
				defer wg.Done()
				listCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				listed, err := target.fetch(listCtx)
				fetchedAt := time.Now()
				if err != nil {
					log.Printf("[upstream] listTools failed for %s: %v", target.name, err)
					var fallback []Tool
					m.mu.Lock()
					// Ignore caller cancellation, any failure after a concurrent
					// success, or an older failure superseded by a newer one.
					if ctx.Err() == nil && target.state.successGen == target.startSuccessGen && target.seq > target.state.lastFailSeq {
						target.state.lastFailSeq = target.seq
						target.state.toolsFetched = fetchedAt
						target.state.toolsFailed = true
					}
					fallback = target.state.tools
					m.mu.Unlock()
					if fallback != nil {
						toolsMu.Lock()
						tools = append(tools, fallback...)
						toolsMu.Unlock()
					}
					return
				}
				if listed == nil {
					listed = []Tool{}
				}
				m.mu.Lock()
				resultTools := listed
				// Apply any successful fetch unless a newer fetch already stored a success.
				if target.seq > target.state.lastSuccessSeq {
					target.state.lastSuccessSeq = target.seq
					target.state.successGen++
					target.state.tools = listed
					target.state.toolsFetched = fetchedAt
					target.state.toolsFailed = false
				} else if target.state.tools != nil {
					resultTools = target.state.tools
				}
				m.mu.Unlock()
				toolsMu.Lock()
				tools = append(tools, resultTools...)
				toolsMu.Unlock()
			}(target)
		}
		wg.Wait()
	}

	sort.Slice(tools, func(i, j int) bool {
		if tools[i].Upstream != tools[j].Upstream {
			return tools[i].Upstream < tools[j].Upstream
		}
		return tools[i].Name < tools[j].Name
	})
	return tools
}

func (m *Manager) CallTool(ctx context.Context, upstream, tool string, arguments any) (*mcp.CallToolResult, error) {
	m.mu.Lock()
	s, ok := m.upstreams[upstream]
	var session *mcp.ClientSession
	var lastErr string
	if ok {
		session = s.session
		lastErr = s.err
	}
	m.mu.Unlock()

	if !ok {
		return nil, fmt.Errorf("unknown upstream %q", upstream)
	}
	if session == nil {
		if lastErr == "" {
			lastErr = "unknown error"
		}
		return nil, fmt.Errorf("upstream %q is not connected (%s)", upstream, lastErr)
	}
	return session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: arguments})
}

func (m *Manager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, name := range m.order {
		if s := m.upstreams[name]; s.session != nil {
			_ = s.session.Close()
			s.session = nil
		}
	}
}
