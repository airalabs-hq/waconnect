package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/airalabs-hq/waconnect/internal/config"
	"github.com/airalabs-hq/waconnect/internal/connector"
	"github.com/airalabs-hq/waconnect/internal/httpserver"
	"github.com/airalabs-hq/waconnect/internal/mcpserver"
	"github.com/airalabs-hq/waconnect/internal/policy"
	"github.com/airalabs-hq/waconnect/internal/store"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(0)
	}

	sub := strings.ToLower(strings.TrimSpace(os.Args[1]))
	args := os.Args[2:]

	var err error
	switch sub {
	case "connect":
		err = cmdConnect(args)
	case "serve":
		err = cmdServe(args)
	case "stdio":
		err = cmdStdio(args)
	case "status":
		err = cmdStatus(args)
	case "pair":
		err = cmdPair(args)
	case "agents":
		err = cmdAgents(args)
	case "stop":
		err = cmdStop(args)
	case "version", "-v", "--version":
		fmt.Printf("waconnect %s\n", config.AppVersion)
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", sub)
		printUsage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Printf(`waconnect %s — 100%% pure-MCP local WhatsApp hub for all your AI agents

Usage:
  waconnect connect [flags]   Start daemon, mint scoped token(s), auto-wire AI agents, verify MCP
  waconnect pair [flags]      Print terminal QR code or generate an 8-digit phone pairing code
  waconnect status [flags]    Check WhatsApp & daemon status (use --wait 120s while pairing)
  waconnect stdio [flags]     Run stdio-to-HTTP MCP proxy shim for stdio-only AI clients
  waconnect serve [flags]     Run the background HTTP + WhatsApp daemon in foreground
  waconnect agents            List connected AI agents and permission scopes
  waconnect stop              Stop the background daemon
  waconnect version           Print version
`, config.AppVersion)
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	addr := fs.String("addr", "", "Loopback bind address (default 127.0.0.1:18742)")
	_ = fs.Parse(args)

	cfg, err := config.Load(*dir, *addr)
	if err != nil {
		return err
	}
	if !cfg.ExplicitAddr {
		if picked, err := connector.PickAvailableLoopbackAddr(cfg.BindAddr); err == nil {
			cfg.BindAddr = picked
		}
	}

	// Bind TCP port FIRST before initializing WhatsApp so port conflicts fail immediately.
	ln, err := net.Listen("tcp", cfg.BindAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.BindAddr, err)
	}
	defer func() { _ = ln.Close() }()
	cfg.BindAddr = ln.Addr().String()

	adminKey, err := cfg.LoadOrCreateAdminKey()
	if err != nil {
		return err
	}

	st, err := store.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	logger := log.New(os.Stderr, "[waconnect] ", log.LstdFlags)
	waMgr := wa.NewManager(cfg.SessionDBPath(), st, logger)
	if err := waMgr.Start(context.Background()); err != nil {
		logger.Printf("warning: initial WhatsApp start error (recoverable via wa_pair): %v", err)
	}
	defer waMgr.Close()

	pol := policy.New(st)
	mcpSvc := mcpserver.New(st, pol, waMgr)
	httpSrv := httpserver.New(cfg, adminKey, st, waMgr, mcpSvc)

	srv := &http.Server{
		Handler:           httpSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	_ = cfg.WriteDaemonMeta(config.DaemonMeta{
		PID:      os.Getpid(),
		BindAddr: cfg.BindAddr,
		Version:  config.AppVersion,
	})
	defer func() { _ = os.Remove(cfg.MetaPath()) }()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Printf("listening on %s (MCP: %s/mcp)", cfg.BindAddr, cfg.BaseURL())
	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func cmdConnect(args []string) error {
	fs := flag.NewFlagSet("connect", flag.ExitOnError)
	agentFlag := fs.String("agent", "auto", "Target AI agent: auto, all, claude-code, claude-desktop, cursor, antigravity, codex, gemini-cli, vscode, openclaw, or custom name")
	mode := fs.String("mode", store.AgentModeReadSend, "Default permission scope: read_send (default) or read_only")
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	addr := fs.String("addr", "", "Loopback bind address (default 127.0.0.1:18742, auto-picks free port if busy)")
	noWrite := fs.Bool("no-write", false, "Do not modify agent config files; output config snippets only")
	asJSON := fs.Bool("json", false, "Emit strict JSON output (ideal for AI agents)")
	_ = fs.Parse(args)

	if !store.ValidAgentMode(*mode) {
		return fmt.Errorf("invalid --mode %q (expected read_send or read_only)", *mode)
	}

	cfg, err := config.Load(*dir, *addr)
	if err != nil {
		return err
	}
	adminKey, err := cfg.LoadOrCreateAdminKey()
	if err != nil {
		return err
	}
	exePath, err := os.Executable()
	if err != nil {
		return err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}

	ctx := context.Background()
	health, startedDaemon, err := connector.EnsureDaemonRunning(ctx, cfg, exePath)
	if err != nil {
		return err
	}

	var targets []string
	switch strings.ToLower(strings.TrimSpace(*agentFlag)) {
	case "", "auto":
		targets = connector.DetectInstalledTargets(home)
	case "all":
		targets = append([]string(nil), connector.SupportedTargets...)
	default:
		for _, part := range strings.Split(*agentFlag, ",") {
			if t := strings.TrimSpace(part); t != "" {
				targets = append(targets, t)
			}
		}
	}

	var results []connector.TargetResult
	for _, target := range targets {
		token, mcpURL, err := connector.MintAgentToken(ctx, cfg, adminKey, target, target, *mode)
		if err != nil {
			results = append(results, connector.TargetResult{Agent: target, Error: err.Error()})
			continue
		}
		tr := connector.ConfigureTarget(target, home, exePath, mcpURL, token, *noWrite)
		tools, verifyErr := connector.VerifyMCPConnection(ctx, mcpURL, token)
		if verifyErr != nil {
			if tr.Error != "" {
				tr.Error += "; "
			}
			tr.Error += "verify failed: " + verifyErr.Error()
		} else {
			tr.VerifiedTools = tools
		}
		results = append(results, tr)
	}

	status := "connected"
	nextStep := "WhatsApp MCP is connected and verified. Use wa_status, wa_unreplied, wa_search, wa_read_thread, wa_firewall, and wa_send_message directly in chat."
	qrASCII := ""
	if !health.Paired {
		status = "awaiting_qr_scan"
		qrASCII = fetchQRASCII(cfg.BaseURL(), adminKey, 6*time.Second)
		nextStep = "MCP is wired and verified, but WhatsApp is not linked yet. Call the wa_pair MCP tool in chat to display the scannable QR code (or pass phone='<countrycode+number>' to wa_pair / run `waconnect pair --phone <number>` for an 8-digit code), then verify with wa_status or `waconnect status --wait 120s`."
	}

	summary := map[string]any{
		"status":            status,
		"daemon_started":    startedDaemon,
		"whatsapp_paired":   health.Paired,
		"whatsapp_state":    health.State,
		"mcp_url":           cfg.BaseURL() + "/mcp",
		"default_mode":      *mode,
		"configured_agents": results,
		"next_step":         nextStep,
	}
	if qrASCII != "" {
		summary["qr_ascii"] = qrASCII
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}

	fmt.Printf("waconnect %s\n", config.AppVersion)
	fmt.Printf("Status:     %s (WhatsApp paired: %v)\n", status, health.Paired)
	fmt.Printf("MCP URL:    %s/mcp\n", cfg.BaseURL())
	fmt.Println("\nConfigured agents:")
	for _, r := range results {
		state := "snippet only"
		if r.Applied {
			state = "configured -> " + r.ConfigPath
		}
		if r.Error != "" {
			state = "error: " + r.Error
		}
		fmt.Printf("  - %-15s [%s] %s (%d MCP tools verified)\n", r.Agent, r.Transport, state, len(r.VerifiedTools))
		if !r.Applied && r.HTTPConfig != nil {
			b, _ := json.MarshalIndent(r.HTTPConfig, "      ", "  ")
			fmt.Printf("      HTTP config:\n      %s\n", string(b))
		}
	}
	if qrASCII != "" {
		fmt.Println("\nScan this QR code in WhatsApp → Settings → Linked Devices → Link a Device:")
		fmt.Println(qrASCII)
	}
	fmt.Printf("\nNext step: %s\n", nextStep)
	return nil
}

func cmdStdio(args []string) error {
	fs := flag.NewFlagSet("stdio", flag.ExitOnError)
	endpoint := fs.String("endpoint", "", "Daemon MCP URL (default active local daemon /mcp)")
	token := fs.String("token", "", "Agent Bearer token (or WACONNECT_TOKEN env)")
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	addr := fs.String("addr", "", "Loopback bind address (default 127.0.0.1:18742, auto-picks free port if busy)")
	_ = fs.Parse(args)

	tok := strings.TrimSpace(*token)
	if tok == "" {
		tok = strings.TrimSpace(os.Getenv("WACONNECT_TOKEN"))
	}
	if tok == "" {
		return fmt.Errorf("--token (or WACONNECT_TOKEN) is required")
	}

	cfg, err := config.Load(*dir, *addr)
	if err != nil {
		return err
	}
	ep := strings.TrimSpace(*endpoint)

	// Best-effort ensure local daemon is running if connecting to loopback.
	if ep == "" || strings.HasPrefix(ep, "http://127.0.0.1") || strings.HasPrefix(ep, "http://localhost") {
		exePath, _ := os.Executable()
		_, _, _ = connector.EnsureDaemonRunning(context.Background(), cfg, exePath)
	}
	if ep == "" {
		ep = cfg.BaseURL() + "/mcp"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return mcpserver.RunStdioProxy(ctx, ep, tok, os.Stdin, os.Stdout)
}

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	addr := fs.String("addr", "", "Daemon address")
	waitDur := fs.Duration("wait", 0, "Wait up to this duration for WhatsApp pairing to complete (e.g. 120s)")
	asJSON := fs.Bool("json", false, "Emit JSON output")
	_ = fs.Parse(args)

	cfg, err := config.Load(*dir, *addr)
	if err != nil {
		return err
	}
	adminKey, err := cfg.LoadOrCreateAdminKey()
	if err != nil {
		return err
	}

	deadline := time.Now().Add(*waitDur)
	for {
		statusData, err := adminGet(cfg.BaseURL()+"/api/status", adminKey)
		if err != nil {
			return fmt.Errorf("daemon not reachable at %s (run `waconnect connect` first): %w", cfg.BaseURL(), err)
		}
		waMap, _ := statusData["whatsapp"].(map[string]any)
		paired, _ := waMap["paired"].(bool)
		if paired || *waitDur <= 0 || time.Now().After(deadline) {
			if *asJSON {
				enc := json.NewEncoder(os.Stdout)
				enc.SetIndent("", "  ")
				return enc.Encode(statusData)
			}
			phoneStr, _ := waMap["phone"].(string)
			if phoneStr == "" {
				phoneStr = "unlinked"
			}
			fmt.Printf("Daemon:     %s (v%v)\n", cfg.BaseURL(), statusData["version"])
			fmt.Printf("WhatsApp:   state=%v paired=%v connected=%v phone=%s\n",
				waMap["state"], waMap["paired"], waMap["connected"], phoneStr)
			if st, ok := statusData["stats"].(map[string]any); ok {
				fmt.Printf("Stats:      chats=%v messages=%v agents=%v blocked_chats=%v\n",
					st["chats"], st["messages"], st["agents"], st["blocked_chats"])
			}
			if !paired {
				fmt.Println("Next step:  Call `wa_pair` in your AI chat (or run `waconnect pair`) to scan the QR code.")
			}
			return nil
		}
		time.Sleep(1500 * time.Millisecond)
	}
}

func cmdPair(args []string) error {
	fs := flag.NewFlagSet("pair", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	addr := fs.String("addr", "", "Daemon address")
	phone := fs.String("phone", "", "Optional phone number with country code for 8-digit pairing code")
	reset := fs.Bool("reset", false, "Unlink any existing WhatsApp session before pairing")
	_ = fs.Parse(args)

	cfg, err := config.Load(*dir, *addr)
	if err != nil {
		return err
	}
	adminKey, err := cfg.LoadOrCreateAdminKey()
	if err != nil {
		return err
	}
	exePath, _ := os.Executable()
	if _, _, err := connector.EnsureDaemonRunning(context.Background(), cfg, exePath); err != nil {
		return err
	}

	if *reset {
		if _, err := adminPost(cfg.BaseURL()+"/api/session/reset", adminKey, map[string]any{"restart_qr": strings.TrimSpace(*phone) == ""}); err != nil {
			return err
		}
	}

	if strings.TrimSpace(*phone) != "" {
		res, err := adminPost(cfg.BaseURL()+"/api/pair/phone", adminKey, map[string]string{"phone": *phone})
		if err != nil {
			return err
		}
		fmt.Printf("WhatsApp 8-digit pairing code: %v\n", res["pairing_code"])
		fmt.Println("Enter it on your phone: WhatsApp → Settings → Linked Devices → Link a Device → Link with phone number instead.")
		return nil
	}

	qrASCII := fetchQRASCII(cfg.BaseURL(), adminKey, 8*time.Second)
	if qrASCII == "" {
		return fmt.Errorf("could not fetch QR code (WhatsApp may already be paired; check `waconnect status` or pass `--reset`)")
	}
	fmt.Println("Open WhatsApp → Settings → Linked Devices → Link a Device and scan:")
	fmt.Println(qrASCII)
	return nil
}

func fetchQRASCII(baseURL, adminKey string, wait time.Duration) string {
	deadline := time.Now().Add(wait)
	restarted := false
	for {
		statusData, err := adminGet(baseURL+"/api/status", adminKey)
		if err == nil {
			waMap, _ := statusData["whatsapp"].(map[string]any)
			if paired, _ := waMap["paired"].(bool); paired {
				return ""
			}
			if qr, _ := waMap["qr_ascii"].(string); qr != "" {
				return qr
			}
			if !restarted {
				restarted = true
				_, _ = adminPost(baseURL+"/api/pair/restart", adminKey, map[string]any{})
			}
		}
		if time.Now().After(deadline) {
			return ""
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func cmdAgents(args []string) error {
	fs := flag.NewFlagSet("agents", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	addr := fs.String("addr", "", "Daemon address")
	_ = fs.Parse(args)

	cfg, err := config.Load(*dir, *addr)
	if err != nil {
		return err
	}
	adminKey, err := cfg.LoadOrCreateAdminKey()
	if err != nil {
		return err
	}
	data, err := adminGet(cfg.BaseURL()+"/api/agents", adminKey)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(data)
}

func cmdStop(args []string) error {
	fs := flag.NewFlagSet("stop", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	_ = fs.Parse(args)

	cfg, err := config.Load(*dir, "")
	if err != nil {
		return err
	}
	meta, err := cfg.ReadDaemonMeta()
	if err != nil {
		return fmt.Errorf("no running daemon metadata found at %s", cfg.MetaPath())
	}
	proc, err := os.FindProcess(meta.PID)
	if err != nil {
		return err
	}
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("signal pid %d: %w", meta.PID, err)
	}
	fmt.Printf("Stopped waconnect daemon (pid %d)\n", meta.PID)
	return nil
}

func adminGet(url, adminKey string) (map[string]any, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Admin-Key", adminKey)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func adminPost(url, adminKey string, payload any) (map[string]any, error) {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Admin-Key", adminKey)
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	return out, nil
}
