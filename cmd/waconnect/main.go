package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
	"github.com/airalabs-hq/waconnect/internal/setup"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		return
	}
	sub := strings.ToLower(strings.TrimSpace(os.Args[1]))
	args := os.Args[2:]
	var err error
	switch sub {
	case "connect":
		err = cmdConnect(args)
	case "pair":
		err = cmdPair(args)
	case "status":
		err = cmdStatus(args)
	case "export":
		err = cmdExport(args)
	case "firewall":
		err = cmdFirewall(args)
	case "schedule":
		err = cmdSchedule(args)
	case "autoreply":
		err = cmdAutoReply(args)
	case "events":
		err = cmdEvents(args)
	case "profiles":
		err = cmdProfiles(args)
	case "calls":
		err = cmdCalls(args)
	case "doctor":
		err = cmdDoctor(args)
	case "service":
		err = cmdService(args)
	case "backup":
		err = cmdBackup(args)
	case "prune":
		err = cmdPrune(args)
	case "stdio":
		err = cmdStdio(args)
	case "serve":
		err = cmdServe(args)
	case "restart":
		err = cmdRestart(args)
	case "stop":
		err = cmdStop(args)
	case "version", "-v", "--version":
		fmt.Printf("waconnect %s\n", mcp.Version)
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
	fmt.Printf(`waconnect %s — Zero-hop pure-MCP local WhatsApp hub

Usage:
  waconnect connect [flags]   Start daemon, verify MCP once, and wire AI agents in parallel
  waconnect pair [flags]      Print terminal QR code or generate an 8-digit phone pairing code
  waconnect status [flags]    Check WhatsApp & sync status via whatsapp://status (--wait 120s)
  waconnect export [flags]    Export a chat or full archive to md, json, jsonl, csv, txt, whatsapp (.txt), or zip (+ media)
  waconnect firewall <cmd>    Manage privacy firewall (list, mode, allow, disallow, block, unblock)
  waconnect schedule <cmd>    Manage scheduled messages (list, add, cancel <id>)
  waconnect autoreply <cmd>   Manage local auto-reply rules (list, add, enable, disable, delete)
  waconnect calls [flags]     List recorded WhatsApp voice/video calls (--chat, --limit, --json)
  waconnect events [flags]    Stream live WhatsApp events over local SSE (/events)
  waconnect profiles [flags]  List configured WhatsApp account profiles (--profile <name>)
  waconnect doctor [flags]    Check binary, daemon, WhatsApp, firewall, ffmpeg, whisper & AI clients
  waconnect service <cmd>     Manage OS login autostart (install, uninstall, status)
  waconnect backup [flags]    Create a safe online backup of session & message DBs (0600, live-safe)
  waconnect prune [flags]     Prune old synced messages & cached media (--older-than 90d, --media-only, --dry-run)
  waconnect stdio [flags]     Self-healing stdio-to-HTTP MCP proxy shim
  waconnect serve [flags]     Run the background MCP + WhatsApp daemon in foreground
  waconnect restart [flags]   Cleanly restart running daemon(s) in place (--profile <name>, --all)
  waconnect stop [flags]      Stop the background daemon (--profile <name>, --all)
  waconnect version           Print version
`, mcp.Version)
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name (default ~/.waconnect, named ~/.waconnect/profiles/<name>)")
	addr := fs.String("addr", "", "Loopback bind address (default 127.0.0.1:18742)")
	webhook := fs.String("webhook-url", "", "Optional webhook URL for HMAC-signed live WhatsApp event push (or WACONNECT_WEBHOOK_URL)")
	webhookSecret := fs.String("webhook-secret", "", "Optional HMAC-SHA256 signing secret for webhook events (or WACONNECT_WEBHOOK_SECRET)")
	proxyURL := fs.String("proxy", "", "Optional HTTP/HTTPS/SOCKS5 proxy URL for WhatsApp traffic (or WACONNECT_PROXY_URL)")
	waLogLevel := fs.String("wa-log-level", "", "WhatsApp protocol log level: ERROR, WARN, INFO, DEBUG (or WACONNECT_WA_LOG_LEVEL)")
	sendDelay := fs.Duration("send-delay", -1, "Minimum delay between sends (default 2s, or WACONNECT_SEND_DELAY_MS)")
	maxPerHr := fs.Int("max-sends-per-hour", 0, "Hourly send cap (default 15, or WACONNECT_MAX_SENDS_PER_HOUR)")
	deviceName := fs.String("device-name", "", "WhatsApp Linked Devices name on fresh pairing (default waconnect, or WACONNECT_DEVICE_NAME)")
	devicePlatform := fs.String("device-platform", "", "Optional WhatsApp Linked Devices platform icon on fresh pairing (default unknown, e.g. desktop, chrome, or WACONNECT_DEVICE_PLATFORM)")
	autoTranscribe := fs.Bool("auto-transcribe", false, "Automatically download and transcribe incoming voice notes locally (or WACONNECT_AUTO_TRANSCRIBE=1)")
	allowNonLoopback := fs.Bool("allow-non-loopback", false, "Allow binding to non-loopback address (for Docker containers behind loopback port-forwarding, or WACONNECT_ALLOW_NON_LOOPBACK=1)")
	_ = fs.Parse(args)

	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, *addr)
	if err != nil {
		return err
	}
	allowNonLoop := *allowNonLoopback
	if !allowNonLoop {
		envV := strings.ToLower(strings.TrimSpace(os.Getenv("WACONNECT_ALLOW_NON_LOOPBACK")))
		allowNonLoop = envV == "1" || envV == "true" || envV == "yes"
	}
	if !allowNonLoop && !isLoopbackBindAddr(cfg.BindAddr) {
		return fmt.Errorf("refusing non-loopback bind address %q — waconnect only binds to 127.0.0.1, localhost, or ::1 (pass --allow-non-loopback inside Docker)", cfg.BindAddr)
	}
	// Acquire exclusive per-profile lock BEFORE opening WhatsApp/SQLite and release LAST
	// on shutdown so two daemons can never race on the same whatsapp_session.db during upgrades.
	dataLock, err := setup.AcquireDataDirLock(context.Background(), cfg.DataDir, 6*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = dataLock.Release() }()
	if !cfg.ExplicitAddr {
		if picked, err := setup.PickAvailableLoopbackAddr(cfg.BindAddr); err == nil {
			cfg.BindAddr = picked
		}
	}
	ln, err := net.Listen("tcp", cfg.BindAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.BindAddr, err)
	}
	defer func() { _ = ln.Close() }()
	cfg.BindAddr = ln.Addr().String()

	tokens, err := setup.LoadOrCreateTokens(cfg.DataDir)
	if err != nil {
		return err
	}
	database, err := db.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()
	if err := database.ApplyEnvFirewallOverrides(context.Background()); err != nil {
		return fmt.Errorf("apply env firewall overrides: %w", err)
	}

	logger := log.New(os.Stderr, "[waconnect] ", log.LstdFlags)
	waMgr := wa.NewManager(cfg.SessionDBPath(), database, logger)
	waMgr.SetDeviceIdentity(*deviceName, *devicePlatform)
	pURL := strings.TrimSpace(*proxyURL)
	if pURL == "" {
		pURL = strings.TrimSpace(os.Getenv("WACONNECT_PROXY_URL"))
	}
	if pURL != "" {
		if err := waMgr.SetProxyURL(pURL); err != nil {
			return fmt.Errorf("invalid proxy URL: %w", err)
		}
	}
	logLvl := strings.TrimSpace(*waLogLevel)
	if logLvl == "" {
		logLvl = strings.TrimSpace(os.Getenv("WACONNECT_WA_LOG_LEVEL"))
	}
	if logLvl != "" {
		waMgr.SetWALogLevel(logLvl)
	}
	if dlDir := strings.TrimSpace(os.Getenv("WACONNECT_DOWNLOAD_DIR")); dlDir != "" {
		waMgr.SetDownloadsDir(filepath.Clean(dlDir))
	}
	if err := waMgr.Start(context.Background()); err != nil {
		logger.Printf("warning: initial WhatsApp start error (recoverable via wa_pair): %v", err)
	}
	defer waMgr.Close()

	svc := mcp.New(database, waMgr, tokens, cfg.DataDir)
	if *autoTranscribe {
		svc.SetAutoTranscribe(true)
	}
	if allowNonLoop {
		svc.SetAllowAnyHost(true)
	}
	if *sendDelay >= 0 || *maxPerHr > 0 {
		svc.SetRateLimit(*sendDelay, *maxPerHr)
	}
	whSecret := strings.TrimSpace(*webhookSecret)
	if whSecret == "" {
		whSecret = strings.TrimSpace(os.Getenv("WACONNECT_WEBHOOK_SECRET"))
	}
	if whSecret != "" {
		svc.SetWebhookSecret(whSecret)
	}
	srv := &http.Server{
		Handler:           svc.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      180 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	myPID := os.Getpid()
	_ = setup.WriteDaemonMeta(cfg.DataDir, setup.DaemonMeta{PID: myPID, BindAddr: cfg.BindAddr, Version: mcp.Version})
	defer setup.RemoveDaemonMetaIfSelf(cfg.DataDir, myPID)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	svc.SetShutdownFunc(stop)
	whURL := strings.TrimSpace(*webhook)
	if whURL == "" {
		whURL = strings.TrimSpace(os.Getenv("WACONNECT_WEBHOOK_URL"))
	}
	svc.StartBackgroundWorkers(ctx, whURL)
	go func() {
		<-ctx.Done()
		sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sCtx)
	}()

	logger.Printf("listening on %s (MCP: %s, SSE: %s/events)", cfg.BindAddr, cfg.MCPURL(), cfg.BaseURL())
	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func cmdConnect(args []string) error {
	fs := flag.NewFlagSet("connect", flag.ExitOnError)
	agentFlag := fs.String("agent", "auto", "Target AI agent: auto, all, "+strings.Join(setup.SupportedTargets, ", ")+", or custom name")
	mode := fs.String("mode", "read_send", "Permission scope: read_send (default) or read_only")
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name for multi-account setups (e.g. work)")
	addr := fs.String("addr", "", "Loopback bind address")
	deviceName := fs.String("device-name", "", "Optional WhatsApp Linked Devices name on fresh pairing (e.g. whatsmeow, or WACONNECT_DEVICE_NAME)")
	devicePlatform := fs.String("device-platform", "", "Optional WhatsApp Linked Devices platform icon on fresh pairing (e.g. desktop, chrome, or WACONNECT_DEVICE_PLATFORM)")
	noWrite := fs.Bool("no-write", false, "Output config snippets without modifying agent config files")
	asJSON := fs.Bool("json", false, "Emit strict JSON output")
	_ = fs.Parse(args)

	if dn := strings.TrimSpace(*deviceName); dn != "" {
		_ = os.Setenv("WACONNECT_DEVICE_NAME", dn)
	}
	if dp := strings.TrimSpace(*devicePlatform); dp != "" {
		_ = os.Setenv("WACONNECT_DEVICE_PLATFORM", dp)
	}

	if *mode != "read_send" && *mode != "read_only" {
		return fmt.Errorf("invalid --mode %q (expected read_send or read_only)", *mode)
	}

	dataDir, normProfile, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, *addr)
	if err != nil {
		return err
	}
	tokens, err := setup.LoadOrCreateTokens(cfg.DataDir)
	if err != nil {
		return err
	}
	tok := tokens.Full
	if *mode == "read_only" {
		tok = tokens.ReadOnly
	}
	exePath, _ := os.Executable()
	stableExe := setup.StableExecutablePath(exePath)
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}

	ctx := context.Background()
	health, startedDaemon, err := setup.EnsureDaemonRunning(ctx, cfg, exePath)
	if err != nil {
		return err
	}

	verifiedTools, err := mcp.ListTools(ctx, cfg.MCPURL(), tok)
	if err != nil {
		return fmt.Errorf("MCP verification failed: %w", err)
	}

	var targets []string
	switch strings.ToLower(strings.TrimSpace(*agentFlag)) {
	case "", "auto":
		targets = setup.DetectInstalledTargets(home)
	case "all":
		targets = append([]string(nil), setup.SupportedTargets...)
	default:
		for _, p := range strings.Split(*agentFlag, ",") {
			if t := strings.TrimSpace(p); t != "" {
				targets = append(targets, t)
			}
		}
	}

	// Wire all target agents in parallel for fast multi-agent setup.
	results := make([]setup.TargetResult, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		wg.Add(1)
		go func(idx int, target string) {
			defer wg.Done()
			results[idx] = setup.ConfigureTargetForProfile(target, home, stableExe, cfg.MCPURL(), tok, normProfile, *noWrite)
		}(i, t)
	}
	wg.Wait()

	status := "connected"
	profFlag := ""
	if normProfile != "" {
		profFlag = " --profile " + normProfile
	}
	nextStep := "WhatsApp MCP is connected and verified. Use wa_brief, wa_chat, wa_search, wa_media, wa_send, wa_manage, wa_call, and wa_firewall directly in chat."
	if !health.Paired {
		status = "awaiting_qr_scan"
		nextStep = fmt.Sprintf("MCP is wired and verified, but WhatsApp is not linked yet. Call `wa_pair` in chat to display the inline PNG/text QR code (or if your agent hasn't reloaded MCP tools yet, run `waconnect pair%s` or `waconnect pair%s --phone <country+digits>`), then confirm with `wa_brief` or `waconnect status%s --wait 120s --json`.", profFlag, profFlag, profFlag)
	}

	summary := map[string]any{
		"status":            status,
		"profile":           profileLabel(normProfile),
		"daemon_started":    startedDaemon,
		"whatsapp_paired":   health.Paired,
		"whatsapp_state":    health.State,
		"mcp_url":           cfg.MCPURL(),
		"mode":              *mode,
		"verified_tools":    verifiedTools,
		"configured_agents": results,
		"next_step":         nextStep,
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}

	fmt.Printf("waconnect %s\n", mcp.Version)
	fmt.Printf("Status:     %s (WhatsApp paired: %v)\n", status, health.Paired)
	fmt.Printf("MCP URL:    %s (%d tools verified)\n", cfg.MCPURL(), len(verifiedTools))
	fmt.Println("\nConfigured agents:")
	for _, r := range results {
		st := "snippet only"
		if r.Applied {
			st = "configured -> " + r.ConfigPath
		}
		if r.Error != "" {
			st = "error: " + r.Error
		}
		fmt.Printf("  - %-15s [%s] %s\n", r.Agent, r.Transport, st)
	}
	fmt.Printf("\nNext step: %s\n", nextStep)
	return nil
}

func cmdStdio(args []string) error {
	fs := flag.NewFlagSet("stdio", flag.ExitOnError)
	endpoint := fs.String("endpoint", "", "Optional explicit daemon MCP URL")
	token := fs.String("token", "", "Bearer token (or WACONNECT_TOKEN env; auto-loaded from profile tokens.json when omitted)")
	readOnly := fs.Bool("read-only", false, "Use the profile's read-only Bearer token when no explicit token is passed")
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name (or WACONNECT_PROFILE env)")
	addr := fs.String("addr", "", "Loopback bind address")
	_ = fs.Parse(args)

	resolvedDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}

	tok := strings.TrimSpace(*token)
	if tok == "" {
		tok = strings.TrimSpace(os.Getenv("WACONNECT_TOKEN"))
	}
	if tok == "" {
		if err := os.MkdirAll(resolvedDir, 0o700); err != nil {
			return err
		}
		tokens, err := setup.LoadOrCreateTokens(resolvedDir)
		if err != nil {
			return err
		}
		if *readOnly {
			tok = tokens.ReadOnly
		} else {
			tok = tokens.Full
		}
	}

	resolveEp := func() string {
		if ep := strings.TrimSpace(*endpoint); ep != "" {
			return setup.NormalizeClientURL(ep)
		}
		if a := strings.TrimSpace(*addr); a != "" {
			return setup.ClientBaseURL(a) + "/mcp"
		}
		if a := strings.TrimSpace(os.Getenv("WACONNECT_ADDR")); a != "" {
			return setup.ClientBaseURL(a) + "/mcp"
		}
		if m, err := setup.ReadDaemonMeta(resolvedDir); err == nil && m.MCPURL() != "" {
			return m.MCPURL()
		}
		return ""
	}
	ensureDaemon := func() (string, error) {
		if ep := strings.TrimSpace(*endpoint); ep != "" {
			normEP := setup.NormalizeClientURL(ep)
			if !setup.IsLoopbackURL(normEP) {
				return normEP, nil
			}
		}
		cfg, err := setup.LoadConfig(resolvedDir, *addr)
		if err != nil {
			return "", err
		}
		exePath, _ := os.Executable()
		if _, _, err := setup.EnsureDaemonRunning(context.Background(), cfg, exePath); err != nil {
			return "", err
		}
		return cfg.MCPURL(), nil
	}

	refreshToken := func() string {
		t, err := setup.LoadOrCreateTokens(resolvedDir)
		if err != nil {
			return ""
		}
		if *readOnly || strings.HasPrefix(tok, "wac_ro_") {
			return t.ReadOnly
		}
		return t.Full
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return mcp.RunStdioProxy(ctx, resolveEp, ensureDaemon, refreshToken, tok, os.Stdin, os.Stdout)
}

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	addr := fs.String("addr", "", "Daemon address")
	waitDur := fs.Duration("wait", 0, "Wait up to this duration for pairing (e.g. 120s)")
	asJSON := fs.Bool("json", false, "Emit JSON output")
	_ = fs.Parse(args)

	dataDir, normProfile, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, *addr)
	if err != nil {
		return err
	}
	if err := ensureProfileDaemonReachable(context.Background(), cfg, normProfile); err != nil {
		return err
	}
	tokens, err := setup.LoadOrCreateTokens(cfg.DataDir)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(*waitDur)
	for {
		txt, err := mcp.ReadResource(context.Background(), cfg.MCPURL(), tokens.Full, "whatsapp://status")
		if err != nil {
			return fmt.Errorf("daemon not reachable at %s (run `waconnect connect` first): %w", cfg.MCPURL(), err)
		}
		var out map[string]any
		_ = json.Unmarshal([]byte(txt), &out)
		paired, _ := out["paired"].(bool)
		if paired || *waitDur <= 0 || time.Now().After(deadline) {
			if *asJSON {
				fmt.Println(txt)
				return nil
			}
			phone, _ := out["phone"].(string)
			if phone == "" {
				phone = "unlinked"
			}
			fmt.Printf("Daemon:     %s (v%s)\n", cfg.BaseURL(), mcp.Version)
			fmt.Printf("WhatsApp:   state=%v paired=%v connected=%v phone=%s\n", out["state"], paired, out["connected"], phone)
			if st, ok := out["stats"].(map[string]any); ok {
				fmt.Printf("Stats:      chats=%v messages=%v contacts=%v blocked_chats=%v\n",
					st["chats"], st["messages"], st["contacts"], st["blocked_chats"])
			}
			if rl, ok := out["rate_limit"].(map[string]any); ok {
				reset := ""
				if r, _ := rl["reset_at"].(string); r != "" {
					reset = " (next reset " + r + ")"
				}
				fmt.Printf("Send quota: %v/%v remaining (delay=%vms)%s\n", rl["remaining"], rl["limit"], rl["delay_ms"], reset)
			}
			if !paired {
				fmt.Println("Next step:  Call `wa_pair` in chat (or run `waconnect pair`) to scan the QR code.")
			}
			return nil
		}
		time.Sleep(1500 * time.Millisecond)
	}
}

func cmdPair(args []string) error {
	fs := flag.NewFlagSet("pair", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	addr := fs.String("addr", "", "Daemon address")
	phone := fs.String("phone", "", "Optional phone number with country code for 8-digit pairing code")
	reset := fs.Bool("reset", false, "Unlink existing session before pairing")
	deviceName := fs.String("device-name", "", "Optional WhatsApp Linked Devices name on fresh pairing (e.g. whatsmeow)")
	devicePlatform := fs.String("device-platform", "", "Optional WhatsApp Linked Devices platform icon on fresh pairing (e.g. desktop, chrome)")
	_ = fs.Parse(args)

	if dn := strings.TrimSpace(*deviceName); dn != "" {
		_ = os.Setenv("WACONNECT_DEVICE_NAME", dn)
	}
	if dp := strings.TrimSpace(*devicePlatform); dp != "" {
		_ = os.Setenv("WACONNECT_DEVICE_PLATFORM", dp)
	}

	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, *addr)
	if err != nil {
		return err
	}
	tokens, err := setup.LoadOrCreateTokens(cfg.DataDir)
	if err != nil {
		return err
	}
	exePath, _ := os.Executable()
	if _, _, err := setup.EnsureDaemonRunning(context.Background(), cfg, exePath); err != nil {
		return err
	}
	callArgs := map[string]any{}
	if strings.TrimSpace(*phone) != "" {
		callArgs["phone"] = strings.TrimSpace(*phone)
	}
	if *reset {
		callArgs["reset"] = true
	}
	if dn := strings.TrimSpace(*deviceName); dn != "" {
		callArgs["device_name"] = dn
	}
	if dp := strings.TrimSpace(*devicePlatform); dp != "" {
		callArgs["device_platform"] = dp
	}
	res, err := mcp.CallTool(context.Background(), cfg.MCPURL(), tokens.Full, "wa_pair", callArgs)
	if err != nil {
		return err
	}
	txt := extractText(res)
	if res.IsError {
		return errors.New(txt)
	}
	fmt.Println(txt)
	return nil
}

func stopProfileDir(dataDir, label string, ignoreNotRunning bool) error {
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}
	m, err := setup.ReadDaemonMeta(cfg.DataDir)
	if err != nil {
		if ignoreNotRunning {
			return nil
		}
		return fmt.Errorf("no running daemon metadata at %s", cfg.MetaPath())
	}
	metaBaseURL := m.BaseURL()
	if metaBaseURL != "" {
		if h, hErr := setup.CheckHealth(context.Background(), metaBaseURL); hErr == nil && !setup.HealthMatchesDataDir(h, cfg.DataDir, true) {
			setup.RemoveDaemonMetaIfSelf(cfg.DataDir, m.PID)
			fmt.Printf("Cleaned up stale daemon metadata for %s (%s is now owned by another profile)\n", label, m.BindAddr)
			return nil
		}
	}
	stopped := false
	if metaBaseURL != "" {
		if toks, tErr := setup.LoadOrCreateTokens(cfg.DataDir); tErr == nil && toks.Full != "" {
			if setup.RequestShutdown(context.Background(), metaBaseURL, toks.Full) == nil {
				stopped = true
			}
		}
	}
	if !stopped {
		proc, err := os.FindProcess(m.PID)
		if err != nil {
			return err
		}
		var sigErr error
		if runtime.GOOS == "windows" {
			sigErr = proc.Kill()
		} else {
			sigErr = proc.Signal(syscall.SIGTERM)
		}
		if sigErr != nil {
			if errors.Is(sigErr, os.ErrProcessDone) || errors.Is(sigErr, syscall.ESRCH) {
				setup.RemoveDaemonMetaIfSelf(cfg.DataDir, m.PID)
				fmt.Printf("Cleaned up stale daemon metadata for %s (pid %d was not running)\n", label, m.PID)
				return nil
			}
			return fmt.Errorf("stop %s pid %d: %w", label, m.PID, sigErr)
		}
	}
	stopURL := cfg.BaseURL()
	if metaBaseURL != "" {
		stopURL = metaBaseURL
	}
	waitCleanExit := func(budget time.Duration) bool {
		deadline := time.Now().Add(budget)
		for time.Now().Before(deadline) {
			h, hErr := setup.CheckHealth(context.Background(), stopURL)
			healthGone := hErr != nil || !setup.HealthMatchesDataDir(h, cfg.DataDir, true)
			if healthGone && setup.WaitDataDirUnlocked(context.Background(), cfg.DataDir, 0) {
				return true
			}
			time.Sleep(50 * time.Millisecond)
		}
		return false
	}
	if !waitCleanExit(12 * time.Second) {
		// Escalate to signal if HTTP /shutdown did not finish releasing SQLite/WhatsApp lock.
		if proc, pErr := os.FindProcess(m.PID); pErr == nil {
			if runtime.GOOS == "windows" {
				_ = proc.Kill()
			} else {
				_ = proc.Signal(syscall.SIGTERM)
			}
		}
		if !waitCleanExit(5 * time.Second) {
			return fmt.Errorf("daemon %s pid %d did not release %s within 17s", label, m.PID, cfg.DataDir)
		}
	}
	fmt.Printf("Stopped waconnect daemon [%s] (pid %d)\n", label, m.PID)
	return nil
}

func cmdStop(args []string) error {
	fs := flag.NewFlagSet("stop", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	all := fs.Bool("all", false, "Stop all configured profiles")
	_ = fs.Parse(args)
	if *all {
		list, err := setup.ListProfiles(context.Background(), *dir)
		if err != nil {
			return err
		}
		if len(list) == 0 {
			fmt.Println("No configured profiles found.")
			return nil
		}
		var errs []string
		for _, p := range list {
			if err := stopProfileDir(p.DataDir, p.Name, true); err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", p.Name, err))
			}
		}
		if len(errs) > 0 {
			return errors.New(strings.Join(errs, "; "))
		}
		return nil
	}
	dataDir, normProf, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	return stopProfileDir(dataDir, profileLabel(normProf), false)
}

func cmdRestart(args []string) error {
	fs := flag.NewFlagSet("restart", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	all := fs.Bool("all", false, "Restart all configured profiles cleanly in place")
	_ = fs.Parse(args)

	exePath, _ := os.Executable()
	ctx := context.Background()

	restartOne := func(dataDir, label string) error {
		if err := stopProfileDir(dataDir, label, true); err != nil {
			return err
		}
		cfg, err := setup.LoadConfig(dataDir, "")
		if err != nil {
			return err
		}
		h, _, err := setup.EnsureDaemonRunning(ctx, cfg, exePath)
		if err != nil {
			return err
		}
		fmt.Printf("Restarted waconnect [%s] -> http://%s (v%s, paired=%v, state=%s)\n", label, cfg.BindAddr, mcp.Version, h.Paired, h.State)
		return nil
	}

	if *all {
		list, err := setup.ListProfiles(ctx, *dir)
		if err != nil {
			return err
		}
		if len(list) == 0 {
			return fmt.Errorf("no configured profiles found — run `waconnect connect` first")
		}
		var errs []string
		for _, p := range list {
			if err := restartOne(p.DataDir, p.Name); err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", p.Name, err))
			}
		}
		if len(errs) > 0 {
			return errors.New(strings.Join(errs, "; "))
		}
		return nil
	}

	dataDir, normProf, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	return restartOne(dataDir, profileLabel(normProf))
}

func cmdExport(args []string) error {
	fs := flag.NewFlagSet("export", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name")
	chat := fs.String("chat", "", "Chat name, phone, or JID (omit to export all non-blocked chats)")
	format := fs.String("format", "md", "Export format: md, json, jsonl, csv, txt, whatsapp (native phone .txt), or zip (_chat.txt + cached media)")
	after := fs.String("after", "", "Start time filter (e.g. 24h, 7d, 30d, today, 2026-11-01)")
	before := fs.String("before", "", "End time filter")
	msgType := fs.String("type", "", "Optional message type filter (e.g. text, image, document, voice_note, template, event)")
	starred := fs.Bool("starred", false, "Export only starred messages")
	outPath := fs.String("out", "", "Optional explicit output file path")
	ownName := fs.String("own-name", "", "Optional display name for your own messages in whatsapp/zip formats (default You)")
	_ = fs.Parse(args)

	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}
	database, err := db.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()

	now := time.Now()
	afterTS, err := db.ParseTimeSpec(*after, now)
	if err != nil {
		return err
	}
	beforeTS, err := db.ParseTimeSpec(*before, now)
	if err != nil {
		return err
	}

	var jids []string
	var label string
	if c := strings.TrimSpace(*chat); c != "" {
		best, _ := database.ResolveChatForRead(c)
		if best == nil {
			return fmt.Errorf("no chat matched %q", c)
		}
		jids = []string{best.JID}
		label = best.Name
	}

	expOpt := db.ExportOptions{
		ChatJIDs:    jids,
		Format:      *format,
		AfterTS:     afterTS,
		BeforeTS:    beforeTS,
		MsgType:     *msgType,
		StarredOnly: *starred,
		OutputPath:  *outPath,
		OutputDir:   filepath.Join(cfg.DataDir, "exports"),
		Label:       label,
		OwnName:     *ownName,
	}
	fmtLow := strings.ToLower(strings.TrimSpace(*format))
	if fmtLow == "zip" || fmtLow == "whatsapp_zip" || fmtLow == "wa_zip" {
		dlDir := resolveDownloadsDir(cfg.DataDir)
		expOpt.MediaResolver = func(_ context.Context, m db.Message) (string, error) {
			cached := wa.CachedMediaPath(dlDir, m)
			if info, sErr := os.Lstat(cached); sErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
				return cached, nil
			}
			return "", os.ErrNotExist
		}
	}
	res, err := database.Export(context.Background(), expOpt)
	if err != nil {
		return err
	}
	extra := ""
	if res.MediaCount > 0 || res.MediaOmitted > 0 {
		extra = fmt.Sprintf(", %d media attached, %d omitted", res.MediaCount, res.MediaOmitted)
	}
	fmt.Printf("Exported %d messages (%d chats, %d bytes%s) as %s -> %s\n", res.MessageCount, res.ChatCount, res.Bytes, extra, res.Format, res.Path)
	if res.Format == "zip" && res.MediaCount == 0 && res.MediaOmitted > 0 {
		fmt.Println("Note: CLI zip export bundles already-cached downloads; use MCP wa_chat(export_format=\"zip\") to download uncached media live.")
	}
	return nil
}

func cmdFirewall(args []string) error {
	action := ""
	parseArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		action = strings.ToLower(strings.TrimSpace(args[0]))
		parseArgs = args[1:]
	}
	fs := flag.NewFlagSet("firewall", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name")
	_ = fs.Parse(parseArgs)

	rest := fs.Args()
	var target string
	if action == "" {
		action = "list"
		if len(rest) >= 1 {
			action = strings.ToLower(strings.TrimSpace(rest[0]))
			rest = rest[1:]
		}
	}
	if len(rest) >= 1 {
		target = strings.TrimSpace(strings.Join(rest, " "))
	}

	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}
	database, err := db.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()

	ctx := context.Background()
	switch action {
	case "list":
	case "mode":
		if target == "" {
			return fmt.Errorf("usage: waconnect firewall mode <blocklist|allowlist|send_allowlist>")
		}
		mode, mErr := database.SetFirewallMode(ctx, target)
		if mErr != nil {
			return mErr
		}
		fmt.Printf("Firewall mode set to: %s\n", mode)
	case "allow":
		if target == "" {
			return fmt.Errorf("usage: waconnect firewall allow <chat>")
		}
		exact, cands := database.ResolveChatAny(target)
		if exact == nil && len(cands) > 0 {
			var b strings.Builder
			fmt.Fprintf(&b, "ambiguous chat %q — specify exact JID or full name:", target)
			for _, c := range cands {
				fmt.Fprintf(&b, "\n  - %s (%s)", c.Name, c.JID)
			}
			return errors.New(b.String())
		}
		if exact == nil {
			return fmt.Errorf("no chat matched %q (pass full international phone digits or exact JID)", target)
		}
		if err := database.SetChatAllowed(ctx, exact.JID, true); err != nil {
			return err
		}
		fmt.Printf("Allowed %s (%s)\n", exact.Name, exact.JID)
	case "disallow":
		if target == "" {
			return fmt.Errorf("usage: waconnect firewall disallow <chat>")
		}
		exact, cands := database.ResolveChatAny(target)
		if exact == nil && len(cands) > 0 {
			var b strings.Builder
			fmt.Fprintf(&b, "ambiguous chat %q — specify exact JID or full name:", target)
			for _, c := range cands {
				fmt.Fprintf(&b, "\n  - %s (%s)", c.Name, c.JID)
			}
			return errors.New(b.String())
		}
		if exact == nil {
			return fmt.Errorf("no allowed chat matched %q", target)
		}
		if err := database.SetChatAllowed(ctx, exact.JID, false); err != nil {
			return err
		}
		fmt.Printf("Removed %s from allowlist\n", exact.JID)
	case "block":
		if target == "" {
			return fmt.Errorf("usage: waconnect firewall block <chat>")
		}
		exact, cands := database.ResolveChat(target)
		if exact == nil && len(cands) > 0 {
			var b strings.Builder
			fmt.Fprintf(&b, "ambiguous chat %q — specify exact JID or full name:", target)
			for _, c := range cands {
				fmt.Fprintf(&b, "\n  - %s (%s)", c.Name, c.JID)
			}
			return errors.New(b.String())
		}
		if exact == nil {
			return fmt.Errorf("no chat matched %q", target)
		}
		if err := database.SetChatBlocked(ctx, exact.JID, true); err != nil {
			return err
		}
		fmt.Printf("Blocked %s (%s)\n", exact.Name, exact.JID)
	case "unblock":
		if target == "" {
			return fmt.Errorf("usage: waconnect firewall unblock <chat>")
		}
		var resolvedJID string
		if strings.Contains(target, "@") {
			resolvedJID = database.ResolveLID(target)
		} else {
			blockedList, err := database.BlockedChats(ctx)
			if err != nil {
				return err
			}
			tLow := strings.ToLower(target)
			tDigits := stripDigits(target)
			var exactMatches, fuzzyMatches []db.Chat
			for _, b := range blockedList {
				if strings.EqualFold(b.JID, target) || strings.EqualFold(b.Name, target) || (tDigits != "" && b.Phone == tDigits) {
					exactMatches = append(exactMatches, b)
					continue
				}
				if strings.Contains(strings.ToLower(b.JID), tLow) ||
					strings.Contains(strings.ToLower(b.Name), tLow) ||
					(tDigits != "" && (strings.Contains(b.Phone, tDigits) || strings.Contains(b.JID, tDigits))) {
					fuzzyMatches = append(fuzzyMatches, b)
				}
			}
			matches := exactMatches
			if len(matches) == 0 {
				matches = fuzzyMatches
			}
			if len(matches) > 1 {
				var mb strings.Builder
				fmt.Fprintf(&mb, "ambiguous blocked chat %q (%d matches) — specify exact JID:", target, len(matches))
				for _, m := range matches {
					fmt.Fprintf(&mb, "\n  - %s (%s)", m.Name, m.JID)
				}
				return errors.New(mb.String())
			}
			if len(matches) == 1 {
				resolvedJID = matches[0].JID
			}
			if resolvedJID == "" {
				return fmt.Errorf("no blocked chat matched %q (run `waconnect firewall list` to see blocked chats)", target)
			}
		}
		if err := database.SetChatBlocked(ctx, resolvedJID, false); err != nil {
			return err
		}
		fmt.Printf("Unblocked %s\n", resolvedJID)
	default:
		return fmt.Errorf("unknown firewall action %q (expected list, mode, allow, disallow, block, or unblock)", action)
	}

	mode := database.FirewallMode()
	allowed, err := database.AllowedChats(ctx)
	if err != nil {
		return err
	}
	blocked, err := database.BlockedChats(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("Firewall mode: %s\n", mode)
	if mode != db.FirewallModeBlocklist || len(allowed) > 0 {
		fmt.Printf("Allowed chats (%d):\n", len(allowed))
		for _, ch := range allowed {
			if ch.Name != "" && ch.Name != ch.JID {
				fmt.Printf("  - %s (%s)\n", ch.Name, ch.JID)
			} else {
				fmt.Printf("  - %s\n", ch.JID)
			}
		}
	}
	fmt.Printf("Blocked chats (%d):\n", len(blocked))
	for _, ch := range blocked {
		if ch.Name != "" && ch.Name != ch.JID {
			fmt.Printf("  - %s (%s)\n", ch.Name, ch.JID)
		} else {
			fmt.Printf("  - %s\n", ch.JID)
		}
	}
	return nil
}

func cmdSchedule(args []string) error {
	action := "list"
	parseArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		action = strings.ToLower(strings.TrimSpace(args[0]))
		parseArgs = args[1:]
	}
	fs := flag.NewFlagSet("schedule", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	statusFilter := fs.String("status", "pending", "Filter status: pending, sent, failed, cancelled, or all")
	chat := fs.String("chat", "", "Recipient name, phone, or JID (for add)")
	at := fs.String("at", "", "Future send time e.g. '30m', '18:30', 'tomorrow 09:00', or RFC3339 (for add)")
	body := fs.String("body", "", "Message text (for add)")
	filePath := fs.String("file", "", "Optional media file path (for add)")
	caption := fs.String("caption", "", "Optional media caption (for add)")
	mediaType := fs.String("media-type", "", "Optional media type: image, video, audio, voice_note, document (for add)")
	replyTo := fs.String("reply-to", "", "Optional message ID to quote-reply (for add)")
	_ = fs.Parse(parseArgs)

	rest := fs.Args()
	if action == "list" && len(rest) > 0 {
		action = strings.ToLower(strings.TrimSpace(rest[0]))
		rest = rest[1:]
	}
	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}
	database, err := db.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()

	ctx := context.Background()
	switch action {
	case "list":
		items, err := database.ListScheduledMessages(ctx, *statusFilter, 50)
		if err != nil {
			return err
		}
		fmt.Printf("Scheduled messages (%d):\n", len(items))
		for _, sm := range items {
			lbl := sm.ChatJID
			if sm.ChatName != "" && sm.ChatName != sm.ChatJID {
				lbl = sm.ChatName + " (" + sm.ChatJID + ")"
			}
			preview := db.RedactOTP(sm.Body)
			if preview == "" {
				preview = db.RedactOTP(sm.Caption)
			}
			if preview == "" {
				preview = sm.FilePath
			}
			fmt.Printf("  - %s [%s] %s -> %s: %s\n", sm.ID, sm.Status, time.Unix(sm.SendAt, 0).Format(time.RFC3339), lbl, preview)
		}
		return nil
	case "add":
		target := strings.TrimSpace(*chat)
		if target == "" || strings.TrimSpace(*at) == "" || (strings.TrimSpace(*body) == "" && strings.TrimSpace(*filePath) == "") {
			return fmt.Errorf("usage: waconnect schedule add --chat <name|phone|jid> --at <time> --body <text> [--file <path>]")
		}
		exact, cands := database.ResolveChat(target)
		if exact == nil {
			if len(cands) > 0 {
				return fmt.Errorf("ambiguous chat %q — specify exact JID or full name", target)
			}
			return fmt.Errorf("no chat matched %q", target)
		}
		if database.IsBlocked(exact.JID) {
			return fmt.Errorf("chat %q is blocked by the privacy firewall", exact.JID)
		}
		sendTS, pErr := db.ParseFutureTime(*at, time.Now())
		if pErr != nil {
			return pErr
		}
		id := newRandomHexID("sched_")
		if err := database.CreateScheduledMessage(ctx, db.ScheduledMessage{
			ID: id, ChatJID: exact.JID, ChatName: exact.Name,
			Body: strings.TrimSpace(*body), FilePath: strings.TrimSpace(*filePath),
			Caption: strings.TrimSpace(*caption), MediaType: strings.TrimSpace(*mediaType),
			ReplyToID: strings.TrimSpace(*replyTo), SendAt: sendTS,
		}); err != nil {
			return err
		}
		fmt.Printf("Scheduled %s -> %s (%s) at %s\n", id, exact.Name, exact.JID, time.Unix(sendTS, 0).Format(time.RFC3339))
		return nil
	case "cancel":
		id := ""
		if len(rest) > 0 {
			id = strings.TrimSpace(rest[0])
		}
		if id == "" {
			return fmt.Errorf("usage: waconnect schedule cancel <id>")
		}
		ok, err := database.CancelScheduledMessage(ctx, id)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no pending scheduled message matched %q", id)
		}
		fmt.Printf("Cancelled %s\n", id)
		return nil
	default:
		return fmt.Errorf("unknown schedule action %q (expected list, add, or cancel)", action)
	}
}

func cmdAutoReply(args []string) error {
	action := "list"
	parseArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		action = strings.ToLower(strings.TrimSpace(args[0]))
		parseArgs = args[1:]
	}
	fs := flag.NewFlagSet("autoreply", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	name := fs.String("name", "", "Rule label")
	chat := fs.String("chat", "", "Optional chat name/phone/JID scope (default: all non-blocked DMs)")
	match := fs.String("match", "", "Optional case-insensitive keyword to match (empty matches any message in scope)")
	reply := fs.String("reply", "", "Reply text to send when triggered")
	cooldown := fs.Duration("cooldown", 5*time.Minute, "Per-chat cooldown duration (min 30s)")
	allowGroups := fs.Bool("allow-groups", false, "Allow global rules to trigger in group chats (default: false)")
	_ = fs.Parse(parseArgs)

	rest := fs.Args()
	if action == "list" && len(rest) > 0 {
		action = strings.ToLower(strings.TrimSpace(rest[0]))
		rest = rest[1:]
	}
	idArg := ""
	if len(rest) > 0 {
		idArg = strings.TrimSpace(rest[0])
	}
	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}
	database, err := db.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()

	ctx := context.Background()
	switch action {
	case "list":
		rules, err := database.ListAutoReplyRules(ctx, false)
		if err != nil {
			return err
		}
		fmt.Printf("Auto-reply rules (%d):\n", len(rules))
		for _, r := range rules {
			state := "disabled"
			if r.Enabled {
				state = "enabled"
			}
			scope := "all DMs"
			if r.ChatJID != "" {
				scope = r.ChatJID
				if r.ChatName != "" && r.ChatName != r.ChatJID {
					scope = r.ChatName + " (" + r.ChatJID + ")"
				}
			} else if !r.DMOnly {
				scope = "all chats"
			}
			mt := "*"
			if r.MatchText != "" {
				mt = fmt.Sprintf("%q", r.MatchText)
			}
			fmt.Printf("  - %s [%s] %s | scope=%s | match=%s | cooldown=%ds -> %s\n", r.ID, state, r.Name, scope, mt, r.CooldownSec, db.RedactOTP(r.ReplyBody))
		}
		return nil
	case "add":
		if strings.TrimSpace(*reply) == "" {
			return fmt.Errorf("usage: waconnect autoreply add --reply <text> [--match <keyword>] [--chat <name>] [--cooldown 5m]")
		}
		var scopeJID, scopeName string
		dmOnly := !*allowGroups
		if c := strings.TrimSpace(*chat); c != "" {
			exact, cands := database.ResolveChat(c)
			if exact == nil {
				if len(cands) > 0 {
					return fmt.Errorf("ambiguous chat %q — pass a fuller name or JID", c)
				}
				return fmt.Errorf("no chat matched %q", c)
			}
			if database.IsBlocked(exact.JID) {
				return fmt.Errorf("chat %q is blocked by the privacy firewall", exact.JID)
			}
			scopeJID = exact.JID
			scopeName = exact.Name
			dmOnly = !exact.IsGroup
		}
		cdSec := int(cooldown.Seconds())
		if cdSec < 30 {
			cdSec = 30
		}
		id := newRandomHexID("ar_")
		if err := database.CreateAutoReplyRule(ctx, db.AutoReplyRule{
			ID: id, Name: strings.TrimSpace(*name), ChatJID: scopeJID, ChatName: scopeName,
			MatchText: strings.TrimSpace(*match), ReplyBody: strings.TrimSpace(*reply),
			DMOnly: dmOnly, CooldownSec: cdSec, Enabled: true,
		}); err != nil {
			return err
		}
		fmt.Printf("Created auto-reply rule %s (cooldown=%ds)\n", id, cdSec)
		return nil
	case "enable", "disable":
		if idArg == "" {
			return fmt.Errorf("usage: waconnect autoreply %s <id>", action)
		}
		ok, err := database.SetAutoReplyEnabled(ctx, idArg, action == "enable")
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no auto-reply rule matched %q", idArg)
		}
		fmt.Printf("Updated %s enabled=%v\n", idArg, action == "enable")
		return nil
	case "delete", "rm":
		if idArg == "" {
			return fmt.Errorf("usage: waconnect autoreply delete <id>")
		}
		ok, err := database.DeleteAutoReplyRule(ctx, idArg)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no auto-reply rule matched %q", idArg)
		}
		fmt.Printf("Deleted %s\n", idArg)
		return nil
	default:
		return fmt.Errorf("unknown autoreply action %q (expected list, add, enable, disable, or delete)", action)
	}
}

func cmdCalls(args []string) error {
	fs := flag.NewFlagSet("calls", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	chat := fs.String("chat", "", "Optional contact name, phone, or JID filter")
	callID := fs.String("call-id", "", "Show full details and transcript for a specific call ID")
	limit := fs.Int("limit", 25, "Max recordings to show")
	jsonOut := fs.Bool("json", false, "Output JSON")
	_ = fs.Parse(args)

	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}
	database, err := db.Open(cfg.AppDBPath())
	if err != nil {
		return err
	}
	defer func() { _ = database.Close() }()

	if cid := strings.TrimSpace(*callID); cid != "" {
		rec, err := database.GetCallRecording(context.Background(), cid)
		if err != nil {
			return err
		}
		if rec == nil {
			return fmt.Errorf("call recording %q not found", cid)
		}
		if *jsonOut {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(rec)
		}
		label := rec.ChatJID
		if rec.ChatName != "" && rec.ChatName != rec.ChatJID {
			label = rec.ChatName + " (" + rec.ChatJID + ")"
		}
		fmt.Printf("Call %s [%s] | %s %s | %s | %ds\n", rec.CallID, rec.Status, rec.Direction, rec.MediaType, label, rec.DurationSec)
		if rec.StartedAt > 0 {
			fmt.Printf("Started: %s\n", time.Unix(rec.StartedAt, 0).Local().Format(time.RFC3339))
		}
		if rec.AudioPath != "" {
			fmt.Printf("Audio WAV: %s\n", rec.AudioPath)
		}
		if rec.VideoPath != "" {
			fmt.Printf("Video H.264: %s\n", rec.VideoPath)
		}
		if rec.MuxedPath != "" {
			fmt.Printf("Muxed MP4: %s\n", rec.MuxedPath)
		}
		if strings.TrimSpace(rec.Transcript) != "" {
			fmt.Printf("Transcript:\n%s\n", rec.Transcript)
		}
		return nil
	}

	var filterJID string
	if c := strings.TrimSpace(*chat); c != "" {
		exact, cands := database.ResolveChat(c)
		if exact != nil {
			filterJID = exact.JID
		} else if len(cands) > 0 {
			return fmt.Errorf("ambiguous chat %q — pass exact JID or fuller name", c)
		} else {
			filterJID = c
		}
	}
	recs, err := database.ListCallRecordings(context.Background(), filterJID, *limit)
	if err != nil {
		return err
	}
	if recs == nil {
		recs = []db.CallRecording{}
	}
	if *jsonOut {
		return json.NewEncoder(os.Stdout).Encode(recs)
	}
	fmt.Printf("Recorded WhatsApp calls (%d):\n", len(recs))
	for _, r := range recs {
		label := r.ChatJID
		if r.ChatName != "" && r.ChatName != r.ChatJID {
			label = r.ChatName + " (" + r.ChatJID + ")"
		}
		artifact := r.MuxedPath
		if artifact == "" {
			artifact = r.AudioPath
		}
		if artifact == "" {
			artifact = r.VideoPath
		}
		fmt.Printf("  - %s [%s] %s %s %ds | %s | %s -> %s\n",
			r.CallID, r.Status, r.Direction, r.MediaType, r.DurationSec,
			time.Unix(r.StartedAt, 0).Local().Format("2006-01-02 15:04"), label, artifact)
	}
	return nil
}

func cmdEvents(args []string) error {
	fs := flag.NewFlagSet("events", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory")
	profile := fs.String("profile", "", "Account profile name")
	addr := fs.String("addr", "", "Daemon address")
	_ = fs.Parse(args)

	dataDir, normProfile, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, *addr)
	if err != nil {
		return err
	}
	if err := ensureProfileDaemonReachable(context.Background(), cfg, normProfile); err != nil {
		return err
	}
	tokens, err := setup.LoadOrCreateTokens(cfg.DataDir)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	url := cfg.BaseURL() + "/events"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tokens.ReadOnly)
	req.Header.Set("Accept", "text/event-stream")

	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return fmt.Errorf("connect %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SSE %s returned HTTP %d", url, resp.StatusCode)
	}

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data: ") {
			fmt.Println(strings.TrimPrefix(line, "data: "))
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return sc.Err()
}

func cmdProfiles(args []string) error {
	fs := flag.NewFlagSet("profiles", flag.ExitOnError)
	dir := fs.String("dir", "", "Base data directory (default ~/.waconnect)")
	asJSON := fs.Bool("json", false, "Emit JSON output")
	_ = fs.Parse(args)

	list, err := setup.ListProfiles(context.Background(), *dir)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(list)
	}
	if len(list) == 0 {
		fmt.Println("No profiles configured yet. Run `waconnect connect` or `waconnect connect --profile work`.")
		return nil
	}
	fmt.Printf("Profiles (%d):\n", len(list))
	for _, p := range list {
		addr := p.BindAddr
		if addr == "" {
			addr = "-"
		}
		fmt.Printf("  - %-12s state=%-12s paired=%-5v addr=%-18s dir=%s\n", p.Name, p.State, p.Paired, addr, p.DataDir)
	}
	return nil
}

func profileLabel(normProfile string) string {
	if normProfile == "" {
		return "default"
	}
	return normProfile
}

func ensureProfileDaemonReachable(ctx context.Context, cfg *setup.Config, normProfile string) error {
	if cfg.ExplicitAddr {
		return nil
	}
	profFlag := ""
	if normProfile != "" {
		profFlag = " --profile " + normProfile
	}
	m, mErr := setup.ReadDaemonMeta(cfg.DataDir)
	hasMeta := mErr == nil && strings.TrimSpace(m.BindAddr) != ""
	h, hErr := setup.CheckHealth(ctx, cfg.BaseURL())
	if hErr != nil || !setup.HealthMatchesDataDir(h, cfg.DataDir, hasMeta) {
		return fmt.Errorf("daemon not running for profile %q (run `waconnect connect%s` first)", profileLabel(normProfile), profFlag)
	}
	return nil
}

func isLoopbackBindAddr(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return false
	}
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" || h == "127.0.0.1" || h == "::1" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func stripDigits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func extractText(res *sdkmcp.CallToolResult) string {
	if res == nil {
		return ""
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdkmcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

func newRandomHexID(prefix string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return prefix + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%s%x", prefix, time.Now().UnixNano()&0xffffffffffff)
}

func cmdDoctor(args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name")
	asJSON := fs.Bool("json", false, "Emit strict JSON output")
	_ = fs.Parse(args)

	dataDir, normProfile, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	exe, _ := os.Executable()

	rep := setup.RunDoctor(context.Background(), setup.DoctorOptions{
		DataDir: dataDir,
		Profile: normProfile,
		ExePath: setup.StableExecutablePath(exe),
	})
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	fmt.Printf("waconnect doctor — %s (%s/%s) | profile: %s\n\n", rep.Version, rep.OS, rep.Arch, rep.Profile)
	for _, c := range rep.Checks {
		icon := "✓"
		switch c.Status {
		case "warn":
			icon = "!"
		case "fail":
			icon = "✗"
		}
		fmt.Printf("  %s %-14s %s\n", icon, c.Name, c.Detail)
		if c.Fix != "" {
			fmt.Printf("                   -> %s\n", c.Fix)
		}
	}
	fmt.Printf("\nSummary: %d failures, %d warnings\n", rep.Failures, rep.Warnings)
	if !rep.OK {
		return fmt.Errorf("doctor found %d failure(s)", rep.Failures)
	}
	return nil
}

func cmdService(args []string) error {
	action := "status"
	parseArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		action = strings.ToLower(strings.TrimSpace(args[0]))
		parseArgs = args[1:]
	}
	fs := flag.NewFlagSet("service", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name")
	autoTranscribe := fs.Bool("auto-transcribe", false, "Pass --auto-transcribe to background daemon")
	_ = fs.Parse(parseArgs)

	dataDir, normProfile, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	exe, _ := os.Executable()
	spec := setup.ServiceSpec{
		DataDir:        dataDir,
		Profile:        normProfile,
		ExePath:        setup.StableExecutablePath(exe),
		AutoTranscribe: *autoTranscribe,
	}

	switch action {
	case "status":
		info, err := setup.GetServiceStatus(runtime.GOOS, "", normProfile)
		if err != nil {
			return err
		}
		if info.Installed {
			fmt.Printf("Autostart service installed (%s): %s\n", info.Platform, info.Path)
		} else {
			fmt.Printf("Autostart service not installed (%s). Run `waconnect service install` to start on login.\n", info.Platform)
		}
		return nil
	case "install":
		info, err := setup.InstallService(spec)
		if err != nil {
			return err
		}
		fmt.Printf("Installed autostart service (%s): %s\n", info.Platform, info.Path)
		return nil
	case "uninstall", "remove":
		info, err := setup.UninstallService(spec)
		if err != nil {
			return err
		}
		fmt.Printf("Removed autostart service (%s): %s\n", info.Platform, info.Path)
		return nil
	default:
		return fmt.Errorf("unknown service action %q (expected status, install, or uninstall)", action)
	}
}

func cmdBackup(args []string) error {
	fs := flag.NewFlagSet("backup", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	profile := fs.String("profile", "", "Account profile name")
	outDir := fs.String("out", "", "Destination folder (default <data-dir>/backups)")
	asJSON := fs.Bool("json", false, "Emit strict JSON output")
	_ = fs.Parse(args)

	dataDir, _, err := setup.ProfileDataDir(*dir, *profile)
	if err != nil {
		return err
	}
	res, err := setup.BackupProfile(context.Background(), dataDir, *outDir)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	fmt.Printf("Backup created: %s\n", res.BackupDir)
	fmt.Printf("Files (%d, %d bytes): %s\n", len(res.Files), res.TotalSize, strings.Join(res.Files, ", "))
	return nil
}

func resolveDownloadsDir(dataDir string) string {
	if dlDir := strings.TrimSpace(os.Getenv("WACONNECT_DOWNLOAD_DIR")); dlDir != "" {
		return filepath.Clean(dlDir)
	}
	return filepath.Join(dataDir, "downloads")
}

func cmdPrune(args []string) error {
	fs := flag.NewFlagSet("prune", flag.ExitOnError)
	dir := fs.String("dir", "", "Data directory (default ~/.waconnect)")
	dataDirFlag := fs.String("data-dir", "", "Data directory (alias for --dir)")
	profile := fs.String("profile", "", "Account profile name")
	olderThan := fs.String("older-than", "90d", "Prune messages & media older than this duration or date (e.g. 90d, 30d, 2w, 2026-01-01)")
	mediaOnly := fs.Bool("media-only", false, "Only remove aged files in downloads directory; keep SQLite messages")
	dryRun := fs.Bool("dry-run", false, "Preview what would be pruned without deleting anything")
	asJSON := fs.Bool("json", false, "Emit strict JSON output")
	_ = fs.Parse(args)

	explicitDir := strings.TrimSpace(*dataDirFlag)
	if explicitDir == "" {
		explicitDir = strings.TrimSpace(*dir)
	}
	dataDir, normProfile, err := setup.ProfileDataDir(explicitDir, *profile)
	if err != nil {
		return err
	}
	cfg, err := setup.LoadConfig(dataDir, "")
	if err != nil {
		return err
	}

	spec := strings.TrimSpace(*olderThan)
	if spec == "" {
		return fmt.Errorf("--older-than is required (e.g. 90d)")
	}
	cutoffUnix, err := db.ParseTimeSpec(spec, time.Now())
	if err != nil {
		return fmt.Errorf("invalid --older-than %q: %w", spec, err)
	}
	if cutoffUnix <= 0 {
		return fmt.Errorf("invalid --older-than %q", spec)
	}

	ctx := context.Background()
	var messagesPruned int64
	if !*mediaOnly {
		if fi, statErr := os.Stat(cfg.AppDBPath()); statErr == nil && !fi.IsDir() {
			var database *db.DB
			if *dryRun {
				database, err = db.OpenReadOnly(cfg.AppDBPath())
			} else {
				database, err = db.Open(cfg.AppDBPath())
			}
			if err != nil {
				return err
			}
			messagesPruned, err = database.PruneOldMessages(ctx, cutoffUnix, *dryRun)
			_ = database.Close()
			if err != nil {
				return fmt.Errorf("prune messages: %w", err)
			}
		}
	}

	dlDir := resolveDownloadsDir(cfg.DataDir)
	var mediaPruned int64
	var mediaBytes int64
	var subDirs []string
	if fi, statErr := os.Stat(dlDir); statErr == nil && fi.IsDir() {
		err = filepath.WalkDir(dlDir, func(path string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				if path != dlDir {
					subDirs = append(subDirs, path)
				}
				return nil
			}
			// Never follow symlinks when pruning cached media.
			if !d.Type().IsRegular() {
				return nil
			}
			info, iErr := d.Info()
			if iErr != nil {
				return nil
			}
			if info.ModTime().Unix() < cutoffUnix {
				mediaPruned++
				mediaBytes += info.Size()
				if !*dryRun {
					if rmErr := os.Remove(path); rmErr != nil && !os.IsNotExist(rmErr) {
						return rmErr
					}
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("prune downloads in %s: %w", dlDir, err)
		}
		if !*dryRun && len(subDirs) > 0 {
			sort.Slice(subDirs, func(i, j int) bool { return len(subDirs[i]) > len(subDirs[j]) })
			for _, sub := range subDirs {
				_ = os.Remove(sub) // Only removes if empty.
			}
		}
	}

	summary := map[string]any{
		"profile":            profileLabel(normProfile),
		"data_dir":           cfg.DataDir,
		"downloads_dir":      dlDir,
		"older_than":         spec,
		"cutoff":             time.Unix(cutoffUnix, 0).Format(time.RFC3339),
		"dry_run":            *dryRun,
		"media_only":         *mediaOnly,
		"messages_pruned":    messagesPruned,
		"media_files_pruned": mediaPruned,
		"media_bytes_freed":  mediaBytes,
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}
	cutoffStr := time.Unix(cutoffUnix, 0).Local().Format(time.RFC3339)
	if *dryRun {
		fmt.Printf("Dry run (cutoff %s): would prune %d message(s) and %d cached media file(s) (%d bytes) in %s\n",
			cutoffStr, messagesPruned, mediaPruned, mediaBytes, cfg.DataDir)
	} else {
		fmt.Printf("Pruned %d message(s) and %d cached media file(s) (%d bytes freed) older than %s\n",
			messagesPruned, mediaPruned, mediaBytes, cutoffStr)
	}
	fmt.Println("Preserved: chats, contacts, lid_map, and privacy firewall rules.")
	return nil
}
