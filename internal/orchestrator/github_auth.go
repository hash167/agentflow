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
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.temporal.io/sdk/temporal"
)

const (
	appJWTBackdate     = 60 * time.Second
	appJWTLifetime     = 9 * time.Minute
	tokenRefreshBuffer = 60 * time.Second
)

// TokenProvider supplies a GitHub API bearer token.
type TokenProvider interface {
	Token(ctx context.Context) (string, error)
	Invalidate()
	AppAuth() bool
	// CommentAuthor is the login that owns AgentFlow's review comments.
	// PAT providers return "", which means look the user up via GET /user.
	// GitHub App installation tokens cannot call /user, so they return
	// "{app-slug}[bot]".
	CommentAuthor(ctx context.Context) (string, error)
}

type staticTokenProvider struct {
	token string
}

func (p staticTokenProvider) Token(context.Context) (string, error) { return p.token, nil }
func (p staticTokenProvider) Invalidate()                           {}
func (p staticTokenProvider) AppAuth() bool                         { return false }
func (p staticTokenProvider) CommentAuthor(context.Context) (string, error) {
	return "", nil
}

// AppTokenProvider mints GitHub App JWTs and caches installation access tokens.
type AppTokenProvider struct {
	AppID          string
	InstallationID string
	Key            *rsa.PrivateKey
	APIBase        string
	HTTP           *http.Client
	Now            func() time.Time

	mu        sync.Mutex
	token     string
	expiresAt time.Time
	botLogin  string
}

func (p *AppTokenProvider) AppAuth() bool { return true }

func (p *AppTokenProvider) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *AppTokenProvider) httpClient() *http.Client {
	if p.HTTP != nil {
		return p.HTTP
	}
	return http.DefaultClient
}

func (p *AppTokenProvider) apiBase() string {
	if p.APIBase != "" {
		return strings.TrimRight(p.APIBase, "/")
	}
	return "https://api.github.com"
}

// Invalidate drops the cached installation token so the next Token call refreshes.
func (p *AppTokenProvider) Invalidate() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.token = ""
	p.expiresAt = time.Time{}
}

// Token returns a cached installation token, refreshing it before expiry.
func (p *AppTokenProvider) Token(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.token != "" && now.Before(p.expiresAt.Add(-tokenRefreshBuffer)) {
		return p.token, nil
	}
	token, expiresAt, err := p.exchange(ctx, now)
	if err != nil {
		return "", err
	}
	p.token = token
	p.expiresAt = expiresAt
	return token, nil
}

func (p *AppTokenProvider) exchange(ctx context.Context, now time.Time) (string, time.Time, error) {
	jwt, err := signAppJWT(p.AppID, p.Key, now)
	if err != nil {
		return "", time.Time{}, err
	}
	url := fmt.Sprintf("%s/app/installations/%s/access_tokens", p.apiBase(), p.InstallationID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("Authorization", "Bearer "+jwt)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")

	resp, err := p.httpClient().Do(req)
	if err != nil {
		return "", time.Time{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", time.Time{}, err
	}
	if resp.StatusCode >= 300 {
		err := fmt.Errorf("exchanging GitHub App installation token: HTTP %d: %.300s", resp.StatusCode, body)
		if !isGitHubRateLimited(resp) && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound) {
			return "", time.Time{}, temporal.NewNonRetryableApplicationError(err.Error(), "GitHubAppAuthError", err)
		}
		return "", time.Time{}, err
	}
	var out struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", time.Time{}, fmt.Errorf("decoding GitHub App installation token: %w", err)
	}
	if out.Token == "" {
		return "", time.Time{}, fmt.Errorf("GitHub App installation token response missing token")
	}
	if out.ExpiresAt.IsZero() {
		out.ExpiresAt = now.Add(50 * time.Minute)
	}
	return out.Token, out.ExpiresAt, nil
}

// CommentAuthor returns the GitHub App bot login ("{slug}[bot]").
// Installation tokens cannot call GET /user, so the slug is read from
// GET /app with an App JWT.
func (p *AppTokenProvider) CommentAuthor(ctx context.Context) (string, error) {
	p.mu.Lock()
	if p.botLogin != "" {
		login := p.botLogin
		p.mu.Unlock()
		return login, nil
	}
	p.mu.Unlock()

	jwt, err := signAppJWT(p.AppID, p.Key, p.now())
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.apiBase()+"/app", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+jwt)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")

	resp, err := p.httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		err := fmt.Errorf("looking up GitHub App slug: HTTP %d: %.300s", resp.StatusCode, body)
		if !isGitHubRateLimited(resp) && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound) {
			return "", temporal.NewNonRetryableApplicationError(err.Error(), "GitHubAppAuthError", err)
		}
		return "", err
	}
	var app struct {
		Slug string `json:"slug"`
	}
	if err := json.Unmarshal(body, &app); err != nil {
		return "", fmt.Errorf("decoding GitHub App slug: %w", err)
	}
	if app.Slug == "" {
		return "", fmt.Errorf("GitHub App response missing slug")
	}
	login := app.Slug + "[bot]"
	p.mu.Lock()
	p.botLogin = login
	p.mu.Unlock()
	return login, nil
}

func signAppJWT(appID string, key *rsa.PrivateKey, now time.Time) (string, error) {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, err := json.Marshal(map[string]any{
		"iat": now.Add(-appJWTBackdate).Unix(),
		"exp": now.Add(appJWTLifetime).Unix(),
		"iss": appID,
	})
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(claims)
	signingInput := header + "." + payload
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("signing GitHub App JWT: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseRSAPrivateKey(pemBytes []byte) (*rsa.PrivateKey, error) {
	normalized := strings.ReplaceAll(string(pemBytes), `\n`, "\n")
	block, _ := pem.Decode([]byte(normalized))
	if block == nil {
		return nil, fmt.Errorf("GitHub App private key is not valid PEM")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("GitHub App private key is invalid: %w", err)
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("GitHub App private key must be RSA")
	}
	return key, nil
}

func githubAppEnv() (appID, installationID, privateKey, privateKeyPath string) {
	return strings.TrimSpace(os.Getenv("GITHUB_APP_ID")),
		strings.TrimSpace(os.Getenv("GITHUB_APP_INSTALLATION_ID")),
		os.Getenv("GITHUB_APP_PRIVATE_KEY"),
		strings.TrimSpace(os.Getenv("GITHUB_APP_PRIVATE_KEY_PATH"))
}

func githubAppConfigured() bool {
	appID, installationID, privateKey, privateKeyPath := githubAppEnv()
	return appID != "" || installationID != "" || strings.TrimSpace(privateKey) != "" || privateKeyPath != ""
}

func nonRetryableAuthError(msg string) error {
	return temporal.NewNonRetryableApplicationError(msg, "GitHubAuthConfigError", nil)
}

// ValidateGitHubAuth checks GitHub App / PAT configuration without minting a token.
func ValidateGitHubAuth(apiBase string) error {
	_, err := githubAuthFromEnv(apiBase)
	return err
}

// githubAuthFromEnv loads GitHub App credentials when any App env var is set,
// otherwise falls back to GITHUB_TOKEN. Partial App config is a hard error.
func githubAuthFromEnv(apiBase string) (TokenProvider, error) {
	appID, installationID, privateKey, privateKeyPath := githubAppEnv()
	if githubAppConfigured() {
		var missing []string
		if appID == "" {
			missing = append(missing, "GITHUB_APP_ID")
		}
		if installationID == "" {
			missing = append(missing, "GITHUB_APP_INSTALLATION_ID")
		}
		if strings.TrimSpace(privateKey) == "" && privateKeyPath == "" {
			missing = append(missing, "GITHUB_APP_PRIVATE_KEY or GITHUB_APP_PRIVATE_KEY_PATH")
		}
		if len(missing) > 0 {
			return nil, nonRetryableAuthError("GitHub App auth is partially configured; missing " + strings.Join(missing, ", "))
		}
		if _, err := strconv.ParseInt(appID, 10, 64); err != nil {
			return nil, nonRetryableAuthError("GITHUB_APP_ID must be numeric")
		}
		if _, err := strconv.ParseInt(installationID, 10, 64); err != nil {
			return nil, nonRetryableAuthError("GITHUB_APP_INSTALLATION_ID must be numeric")
		}
		pemBytes := []byte(privateKey)
		if strings.TrimSpace(privateKey) == "" {
			raw, err := os.ReadFile(privateKeyPath)
			if err != nil {
				return nil, nonRetryableAuthError("cannot read GITHUB_APP_PRIVATE_KEY_PATH: " + err.Error())
			}
			pemBytes = raw
		}
		key, err := parseRSAPrivateKey(pemBytes)
		if err != nil {
			return nil, nonRetryableAuthError(err.Error())
		}
		return &AppTokenProvider{
			AppID:          appID,
			InstallationID: installationID,
			Key:            key,
			APIBase:        apiBase,
			HTTP:           http.DefaultClient,
		}, nil
	}

	token := os.Getenv("GITHUB_TOKEN")
	if token == "" {
		return nil, temporal.NewNonRetryableApplicationError("the github sink/poller requires GITHUB_TOKEN or GitHub App credentials (GITHUB_APP_ID, GITHUB_APP_INSTALLATION_ID, GITHUB_APP_PRIVATE_KEY)", "MissingGitHubToken", nil)
	}
	return staticTokenProvider{token: token}, nil
}
