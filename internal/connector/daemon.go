package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/airalabs-hq/waconnect/internal/config"
)

type HealthResponse struct {
	OK        bool   `json:"ok"`
	Service   string `json:"service"`
	Version   string `json:"version"`
	State     string `json:"state"`
	Paired    bool   `json:"paired"`
	Connected bool   `json:"connected"`
}

// CheckHealth probes the local waconnect daemon without leaking personal data.
func CheckHealth(ctx context.Context, baseURL string) (*HealthResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/healthz", nil)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("healthz returned HTTP %d", resp.StatusCode)
	}
	var h HealthResponse
	if err := json.NewDecoder(resp.Body).Decode(&h); err != nil {
		return nil, err
	}
	if !h.OK || h.Service != "waconnect" {
		return nil, fmt.Errorf("non-waconnect service listening at %s", baseURL)
	}
	return &h, nil
}

// PickAvailableLoopbackAddr returns addr if free; otherwise probes consecutive loopback ports
// (and finally an OS-assigned free loopback port) so startup never collides with existing dev servers.
func PickAvailableLoopbackAddr(addr string) (string, error) {
	if isAddrFree(addr) {
		return addr, nil
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		host = "127.0.0.1"
		portStr = "18742"
	}
	if host == "" {
		host = "127.0.0.1"
	}
	basePort, err := strconv.Atoi(portStr)
	if err != nil || basePort <= 0 {
		basePort = 18742
	}
	for offset := 1; offset <= 40; offset++ {
		cand := net.JoinHostPort(host, strconv.Itoa(basePort+offset))
		if isAddrFree(cand) {
			return cand, nil
		}
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		return "", fmt.Errorf("find free loopback port: %w", err)
	}
	picked := ln.Addr().String()
	_ = ln.Close()
	return picked, nil
}

func isAddrFree(addr string) bool {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}

// EnsureDaemonRunning starts `waconnect serve` as a detached background process if not already listening.
// Returns (health, startedNew, err). Never blocks or hangs the caller's shell.
func EnsureDaemonRunning(ctx context.Context, cfg *config.Config, exePath string) (*HealthResponse, bool, error) {
	if h, err := CheckHealth(ctx, cfg.BaseURL()); err == nil && h.OK {
		return h, false, nil
	}

	// If another service occupies the default port and the user didn't explicitly pin --addr,
	// automatically pick a free loopback port so `connect` always succeeds on the first try.
	if !cfg.ExplicitAddr {
		if picked, err := PickAvailableLoopbackAddr(cfg.BindAddr); err == nil {
			cfg.BindAddr = picked
		}
	} else if !isAddrFree(cfg.BindAddr) {
		return nil, false, fmt.Errorf("address %s is already in use by another process (omit --addr to auto-pick a free port, or pass a different --addr)", cfg.BindAddr)
	}

	if exePath == "" {
		var err error
		exePath, err = os.Executable()
		if err != nil {
			return nil, false, fmt.Errorf("resolve executable: %w", err)
		}
	}

	logFile, err := os.OpenFile(cfg.LogPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, false, fmt.Errorf("open daemon log: %w", err)
	}
	devNull, _ := os.Open(os.DevNull)

	cmd := exec.Command(exePath, "serve", "--dir", cfg.DataDir, "--addr", cfg.BindAddr)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	detachProcess(cmd)

	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		if devNull != nil {
			_ = devNull.Close()
		}
		return nil, false, fmt.Errorf("start background daemon: %w", err)
	}
	// Release child handles so this CLI process exits cleanly while daemon lives on.
	_ = cmd.Process.Release()
	_ = logFile.Close()
	if devNull != nil {
		_ = devNull.Close()
	}

	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		if h, err := CheckHealth(ctx, cfg.BaseURL()); err == nil && h.OK {
			return h, true, nil
		}
		time.Sleep(150 * time.Millisecond)
	}
	return nil, true, fmt.Errorf("daemon started but did not become healthy at %s (check %s)", cfg.BaseURL(), cfg.LogPath())
}

// MintAgentToken calls the local daemon admin API to create/rotate a scoped token for an AI agent.
func MintAgentToken(ctx context.Context, cfg *config.Config, adminKey, name, agentType, mode string) (string, string, error) {
	payload, _ := json.Marshal(map[string]string{
		"name":       name,
		"agent_type": agentType,
		"mode":       mode,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.BaseURL()+"/api/agents", bytes.NewReader(payload))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Key", adminKey)

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("mint agent token: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return "", "", fmt.Errorf("mint agent token failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out struct {
		Token  string `json:"token"`
		MCPURL string `json:"mcp_url"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", "", err
	}
	return out.Token, out.MCPURL, nil
}

type bearerRoundTripper struct {
	base  http.RoundTripper
	token string
}

func (b *bearerRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	r2 := r.Clone(r.Context())
	r2.Header.Set("Authorization", "Bearer "+b.token)
	return b.base.RoundTrip(r2)
}

// VerifyMCPConnection executes a real MCP initialize + tools/list round-trip over Streamable HTTP
// using the official go-sdk client to guarantee the connection actually works end-to-end.
func VerifyMCPConnection(ctx context.Context, mcpURL, token string) ([]string, error) {
	verifyCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	httpClient := &http.Client{
		Timeout: 8 * time.Second,
		Transport: &bearerRoundTripper{
			base:  http.DefaultTransport,
			token: token,
		},
	}

	client := mcp.NewClient(&mcp.Implementation{
		Name:    "waconnect-verifier",
		Version: config.AppVersion,
	}, nil)

	session, err := client.Connect(verifyCtx, &mcp.StreamableClientTransport{
		Endpoint:             mcpURL,
		HTTPClient:           httpClient,
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("mcp handshake failed: %w", err)
	}
	defer func() { _ = session.Close() }()

	res, err := session.ListTools(verifyCtx, nil)
	if err != nil {
		return nil, fmt.Errorf("mcp tools/list failed: %w", err)
	}
	names := make([]string, 0, len(res.Tools))
	for _, t := range res.Tools {
		names = append(names, t.Name)
	}
	return names, nil
}
