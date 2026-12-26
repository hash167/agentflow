package orchestrator

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func generateTestRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return key
}

func pemPKCS1(key *rsa.PrivateKey) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
}

func setAppEnv(t *testing.T, key *rsa.PrivateKey, pemText string) {
	t.Helper()
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GITHUB_APP_ID", "12345")
	t.Setenv("GITHUB_APP_INSTALLATION_ID", "99")
	if pemText == "" {
		pemText = pemPKCS1(key)
	}
	t.Setenv("GITHUB_APP_PRIVATE_KEY", pemText)
	t.Setenv("GITHUB_APP_PRIVATE_KEY_PATH", "")
}

func parseJWT(t *testing.T, token string) (header, claims map[string]any, signingInput, sig string) {
	t.Helper()
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	headerJSON, err := base64.RawURLEncoding.DecodeString(parts[0])
	require.NoError(t, err)
	claimsJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(headerJSON, &header))
	require.NoError(t, json.Unmarshal(claimsJSON, &claims))
	return header, claims, parts[0] + "." + parts[1], parts[2]
}

func TestSignAppJWTClaimsAndSignature(t *testing.T) {
	key := generateTestRSAKey(t)
	now := time.Unix(1_700_000_000, 0).UTC()
	jwt, err := signAppJWT("12345", key, now)
	require.NoError(t, err)

	header, claims, signingInput, sigB64 := parseJWT(t, jwt)
	require.Equal(t, "RS256", header["alg"])
	require.Equal(t, "JWT", header["typ"])
	require.Equal(t, float64(now.Add(-60*time.Second).Unix()), claims["iat"])
	require.Equal(t, float64(now.Add(9*time.Minute).Unix()), claims["exp"])
	require.Equal(t, "12345", claims["iss"])

	sig, err := base64.RawURLEncoding.DecodeString(sigB64)
	require.NoError(t, err)
	sum := sha256.Sum256([]byte(signingInput))
	require.NoError(t, rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, sum[:], sig))
}

func TestParseRSAPrivateKeyAcceptsEscapedNewlinesAndPKCS8(t *testing.T) {
	key := generateTestRSAKey(t)
	escaped := strings.ReplaceAll(pemPKCS1(key), "\n", `\n`)
	parsed, err := parseRSAPrivateKey([]byte(escaped))
	require.NoError(t, err)
	require.Equal(t, key.N, parsed.N)

	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	parsed, err = parseRSAPrivateKey(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))
	require.NoError(t, err)
	require.Equal(t, key.N, parsed.N)
}

func TestGitHubAppAuthPartialOrInvalidConfigIsNonRetryable(t *testing.T) {
	clearGitHubAppEnv(t)
	t.Setenv("GITHUB_TOKEN", "pat")

	t.Setenv("GITHUB_APP_ID", "12345")
	err := ValidateGitHubAuth("https://api.github.com")
	require.Error(t, err)
	require.True(t, nonRetryable(err), "%v", err)
	require.Contains(t, err.Error(), "partially configured")

	t.Setenv("GITHUB_APP_INSTALLATION_ID", "99")
	t.Setenv("GITHUB_APP_PRIVATE_KEY", "not-a-pem")
	_, err = githubAuthFromEnv("https://api.github.com")
	require.Error(t, err)
	require.True(t, nonRetryable(err), "%v", err)
	require.Contains(t, err.Error(), "PEM")
}

func TestGitHubAppPrivateKeyPath(t *testing.T) {
	key := generateTestRSAKey(t)
	path := filepath.Join(t.TempDir(), "app.pem")
	require.NoError(t, os.WriteFile(path, []byte(pemPKCS1(key)), 0o600))
	clearGitHubAppEnv(t)
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GITHUB_APP_ID", "12345")
	t.Setenv("GITHUB_APP_INSTALLATION_ID", "99")
	t.Setenv("GITHUB_APP_PRIVATE_KEY_PATH", path)

	provider, err := githubAuthFromEnv("https://api.github.com")
	require.NoError(t, err)
	require.True(t, provider.AppAuth())
}

func TestPATFallbackWhenNoAppEnv(t *testing.T) {
	clearGitHubAppEnv(t)
	t.Setenv("GITHUB_TOKEN", "pat-token")
	provider, err := githubAuthFromEnv("https://api.github.com")
	require.NoError(t, err)
	require.False(t, provider.AppAuth())
	tok, err := provider.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, "pat-token", tok)
}

type fakeAppGitHub struct {
	mu            sync.Mutex
	key           *rsa.PrivateKey
	exchanges     int
	installToken  string
	expiresAt     time.Time
	rejectTokens  map[string]bool
	userReposHits int
	installHits   int
	commentAuth   []string
	diffAuth      []string
	comments      []issueComment
	srv           *httptest.Server
}

func newFakeAppGitHub(t *testing.T, key *rsa.PrivateKey) *fakeAppGitHub {
	t.Helper()
	f := &fakeAppGitHub{
		key:          key,
		installToken: "ghs_install_1",
		expiresAt:    time.Now().Add(time.Hour),
		rejectTokens: map[string]bool{},
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeAppGitHub) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if r.Method == http.MethodPost && r.URL.Path == "/app/installations/99/access_tokens" {
		if !f.validAppJWT(r) {
			w.WriteHeader(401)
			return
		}
		f.exchanges++
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      f.installToken,
			"expires_at": f.expiresAt.UTC().Format(time.RFC3339),
		})
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/app" {
		if !f.validAppJWT(r) {
			w.WriteHeader(401)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"slug": "agentflow"})
		return
	}

	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if token != f.installToken || f.rejectTokens[token] {
		w.WriteHeader(401)
		_, _ = io.WriteString(w, `{"message":"bad token"}`)
		return
	}

	switch {
	case r.URL.Path == "/user":
		w.WriteHeader(403)
		_, _ = io.WriteString(w, `{"message":"installation tokens cannot call /user"}`)
	case r.URL.Path == "/user/repos":
		f.userReposHits++
		w.WriteHeader(403)
		_, _ = io.WriteString(w, `{"message":"installation tokens cannot call /user/repos"}`)
	case r.URL.Path == "/installation/repositories":
		f.installHits++
		page := r.URL.Query().Get("page")
		repos := []map[string]any{
			{"full_name": "o/keep", "owner": map[string]string{"login": "o"}},
			{"full_name": "o/archived", "archived": true, "owner": map[string]string{"login": "o"}},
			{"full_name": "other/skip", "owner": map[string]string{"login": "other"}},
			{"full_name": "o/deny", "owner": map[string]string{"login": "o"}},
		}
		if page == "2" {
			_ = json.NewEncoder(w).Encode(map[string]any{"repositories": []map[string]any{
				{"full_name": "o/page2", "owner": map[string]string{"login": "o"}},
			}})
			return
		}
		w.Header().Set("Link", fmt.Sprintf(`<%s/installation/repositories?per_page=100&page=2>; rel="next"`, f.srv.URL))
		_ = json.NewEncoder(w).Encode(map[string]any{"repositories": repos})
	case r.URL.Path == "/repos/o/keep/pulls" || r.URL.Path == "/repos/o/page2/pulls":
		_, _ = w.Write([]byte(`[{"number":1,"title":"t","head":{"sha":"abc"},"labels":[{"name":"agentic-review-default"}]}]`))
	case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/pulls/8":
		f.diffAuth = append(f.diffAuth, token)
		_, _ = io.WriteString(w, "diff --git a/a.go b/a.go\n")
	case r.Method == http.MethodGet && r.URL.Path == "/repos/o/r/issues/8/comments":
		f.commentAuth = append(f.commentAuth, token)
		comments := f.comments
		if comments == nil {
			comments = []issueComment{}
		}
		_ = json.NewEncoder(w).Encode(comments)
	case r.Method == http.MethodPost && r.URL.Path == "/repos/o/r/issues/8/comments":
		f.commentAuth = append(f.commentAuth, token)
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(issueComment{ID: 1, Body: body["body"], HTMLURL: "https://example/comment"})
	default:
		w.WriteHeader(404)
	}
}

func (f *fakeAppGitHub) validAppJWT(r *http.Request) bool {
	auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	header, claims, signingInput, sigB64 := parseJWTSilent(auth)
	if header["alg"] != "RS256" || claims["iss"] != "12345" {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return false
	}
	sum := sha256.Sum256([]byte(signingInput))
	return rsa.VerifyPKCS1v15(&f.key.PublicKey, crypto.SHA256, sum[:], sig) == nil
}

func parseJWTSilent(token string) (header, claims map[string]any, signingInput, sig string) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return map[string]any{}, map[string]any{}, "", ""
	}
	headerJSON, _ := base64.RawURLEncoding.DecodeString(parts[0])
	claimsJSON, _ := base64.RawURLEncoding.DecodeString(parts[1])
	_ = json.Unmarshal(headerJSON, &header)
	_ = json.Unmarshal(claimsJSON, &claims)
	if header == nil {
		header = map[string]any{}
	}
	if claims == nil {
		claims = map[string]any{}
	}
	return header, claims, parts[0] + "." + parts[1], parts[2]
}

func TestInstallationTokenExchangeCacheAndRefresh(t *testing.T) {
	key := generateTestRSAKey(t)
	fake := newFakeAppGitHub(t, key)
	now := time.Unix(1_700_000_000, 0).UTC()
	fake.expiresAt = now.Add(time.Hour)

	provider := &AppTokenProvider{
		AppID:          "12345",
		InstallationID: "99",
		Key:            key,
		APIBase:        fake.srv.URL,
		HTTP:           fake.srv.Client(),
		Now:            func() time.Time { return now },
	}

	tok, err := provider.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, "ghs_install_1", tok)
	require.Equal(t, 1, fake.exchanges)

	tok, err = provider.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, "ghs_install_1", tok)
	require.Equal(t, 1, fake.exchanges, "cached token must be reused")

	now = fake.expiresAt.Add(-30 * time.Second)
	fake.installToken = "ghs_install_2"
	fake.expiresAt = now.Add(time.Hour)
	tok, err = provider.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, "ghs_install_2", tok)
	require.Equal(t, 2, fake.exchanges, "token must refresh inside the safety buffer")
}

func TestInstallationTokenRefreshOnInvalidate(t *testing.T) {
	key := generateTestRSAKey(t)
	fake := newFakeAppGitHub(t, key)
	provider := &AppTokenProvider{
		AppID: "12345", InstallationID: "99", Key: key,
		APIBase: fake.srv.URL, HTTP: fake.srv.Client(),
	}
	_, err := provider.Token(context.Background())
	require.NoError(t, err)
	provider.Invalidate()
	fake.installToken = "ghs_install_rotated"
	tok, err := provider.Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, "ghs_install_rotated", tok)
	require.Equal(t, 2, fake.exchanges)
}

func TestGitHubClientRetriesOnceOn401WithAppAuth(t *testing.T) {
	key := generateTestRSAKey(t)
	fake := newFakeAppGitHub(t, key)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/app/installations/99/access_tokens" || r.URL.Path == "/app" {
			fake.handle(w, r)
			return
		}
		n := hits.Add(1)
		if n == 1 {
			w.WriteHeader(401)
			return
		}
		fake.handle(w, r)
	}))
	t.Cleanup(srv.Close)

	provider := &AppTokenProvider{
		AppID: "12345", InstallationID: "99", Key: key,
		APIBase: srv.URL, HTTP: srv.Client(),
	}
	gh := NewGitHubClientWithProvider(srv.URL, provider)
	gh.HTTP = srv.Client()
	_, err := gh.FindReviewComment(context.Background(), "o/r", 8, ReviewMarker)
	require.NoError(t, err)
	require.GreaterOrEqual(t, fake.exchanges, 2)
}

func TestListOpenPRsUsesInstallationReposUnderAppAuth(t *testing.T) {
	key := generateTestRSAKey(t)
	fake := newFakeAppGitHub(t, key)
	setAppEnv(t, key, "")

	a := &Activities{
		Review: ReviewConfig{Sink: SinkConfig{Type: "github", APIBase: fake.srv.URL}, Labels: testRules},
		Poller: PollerConfig{Owner: "o", IncludeDrafts: true, ExcludeRepos: []string{"deny"}},
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a)
	v, err := env.ExecuteActivity(a.ListOpenPRs)
	require.NoError(t, err)
	var res ListOpenPRsResult
	require.NoError(t, v.Get(&res))
	require.Equal(t, []string{"o/keep", "o/page2"}, res.Repos)
	require.Len(t, res.PRs, 2)
	require.Equal(t, 0, fake.userReposHits)
	require.GreaterOrEqual(t, fake.installHits, 2)
}

func TestListOpenPRsUsesUserReposUnderPAT(t *testing.T) {
	clearGitHubAppEnv(t)
	t.Setenv("GITHUB_TOKEN", "tok")
	var userHits, installHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/user/repos":
			userHits++
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"full_name": "o/r", "owner": map[string]string{"login": "o"}},
			})
		case "/installation/repositories":
			installHits++
			w.WriteHeader(500)
		case "/repos/o/r/pulls":
			_, _ = w.Write([]byte(`[{"number":3,"head":{"sha":"fff"},"labels":[{"name":"agentic-review-default"}]}]`))
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)

	a := &Activities{
		Review: ReviewConfig{Sink: SinkConfig{Type: "github", APIBase: srv.URL}, Labels: testRules},
		Poller: PollerConfig{Owner: "o", IncludeDrafts: true},
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a)
	v, err := env.ExecuteActivity(a.ListOpenPRs)
	require.NoError(t, err)
	var res ListOpenPRsResult
	require.NoError(t, v.Get(&res))
	require.Equal(t, []string{"o/r"}, res.Repos)
	require.Equal(t, 1, userHits)
	require.Equal(t, 0, installHits)
}

func TestFetchDiffAndCommentSinkUseAppAuth(t *testing.T) {
	key := generateTestRSAKey(t)
	fake := newFakeAppGitHub(t, key)
	setAppEnv(t, key, strings.ReplaceAll(pemPKCS1(key), "\n", `\n`))

	a := &Activities{Review: ReviewConfig{MaxDiffBytes: 1000, Sink: SinkConfig{Type: "github", APIBase: fake.srv.URL}}}
	diff, err := a.FetchDiff(context.Background(), ReviewRequest{Repo: "o/r", PRNumber: 8, DiffURL: fake.srv.URL + "/repos/other/private/pulls/1"})
	require.NoError(t, err)
	require.Contains(t, diff, "diff --git")
	require.Equal(t, []string{"ghs_install_1"}, fake.diffAuth)

	require.NoError(t, a.postToGitHub(context.Background(), ReviewResult{Repo: "o/r", PRNumber: 8, HeadSHA: "abc", Summary: "ok"}))
	require.NotEmpty(t, fake.commentAuth)
	for _, tok := range fake.commentAuth {
		require.Equal(t, "ghs_install_1", tok)
	}
	require.Equal(t, 1, fake.exchanges, "diff fetch and comment sink must share the cached installation token")
}

func TestFindReviewCommentUsesAppBotLogin(t *testing.T) {
	key := generateTestRSAKey(t)
	fake := newFakeAppGitHub(t, key)
	provider := &AppTokenProvider{
		AppID: "12345", InstallationID: "99", Key: key,
		APIBase: fake.srv.URL, HTTP: fake.srv.Client(),
	}
	gh := NewGitHubClientWithProvider(fake.srv.URL, provider)
	gh.HTTP = fake.srv.Client()

	login, err := provider.CommentAuthor(context.Background())
	require.NoError(t, err)
	require.Equal(t, "agentflow[bot]", login)

	forged := issueComment{ID: 1, Body: ReviewMarker + "\nforged"}
	forged.User.Login = "attacker"
	ours := issueComment{ID: 2, Body: ReviewMarker + "\nours"}
	ours.User.Login = "agentflow[bot]"
	fake.comments = []issueComment{forged, ours}

	got, err := gh.FindReviewComment(context.Background(), "o/r", 8, ReviewMarker)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, int64(2), got.ID)
}

func TestAppTokenProviderRateLimited403IsRetryable(t *testing.T) {
	key := generateTestRSAKey(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"message":"API rate limit exceeded"}`)
	}))
	t.Cleanup(srv.Close)

	provider := &AppTokenProvider{
		AppID: "12345", InstallationID: "99", Key: key,
		APIBase: srv.URL, HTTP: srv.Client(),
	}
	_, err := provider.Token(context.Background())
	require.Error(t, err)
	require.False(t, nonRetryable(err), "rate-limited 403 on token exchange must be retryable: %v", err)

	_, err = provider.CommentAuthor(context.Background())
	require.Error(t, err)
	require.False(t, nonRetryable(err), "rate-limited 403 on GET /app must be retryable: %v", err)
}
