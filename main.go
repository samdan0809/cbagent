// cbagents - CLI client for the local CodeBuddy Agents Web channel
// (the ws://127.0.0.1:20845/ws protocol behind agents-web-entry.js).
//
// Subcommands:
//
//	pair <link-or-token>   exchange #pair= token for a clientToken and store it
//	methods                list RPC methods / events exposed by the host
//	sessions               list conversations from the cached snapshot
//	ask [-cid id] [-cwd d] [-mode m] [-timeout 10m] [prompt]   call the AI
//	raw                    connect and dump every frame for protocol debugging
package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
)

type config struct {
	Addr        string `json:"addr"`
	ClientToken string `json:"clientToken"`
}

const localConfigFile = "cbagents.json"

// codebuddyDataDirs returns candidate CodeBuddy application-data directories,
// following the VSCode-fork convention which differs per OS:
//
//	windows: %APPDATA%\<edition>
//	darwin:  ~/Library/Application Support/<edition>  (plus XDG/home-dot fallbacks)
//	linux:   ${XDG_CONFIG_HOME:-~/.config}/<edition>
//
// Editions: "CodeBuddy CN" (Chinese install) first, then international "CodeBuddy".
func codebuddyDataDirs() []string {
	editions := []string{"CodeBuddy CN", "CodeBuddy"}
	var bases []string
	home, _ := os.UserHomeDir()
	switch runtime.GOOS {
	case "windows":
		b := os.Getenv("APPDATA")
		if b == "" {
			b = filepath.Join(home, "AppData", "Roaming")
		}
		bases = append(bases, b)
	case "darwin":
		bases = append(bases, filepath.Join(home, "Library", "Application Support"))
		if x := os.Getenv("XDG_CONFIG_HOME"); x != "" {
			bases = append(bases, x)
		}
		bases = append(bases, filepath.Join(home, ".config"))
	default: // linux & others
		if x := os.Getenv("XDG_CONFIG_HOME"); x != "" {
			bases = append(bases, x)
		}
		bases = append(bases, filepath.Join(home, ".config"))
	}
	var out []string
	for _, b := range bases {
		for _, e := range editions {
			out = append(out, filepath.Join(b, e))
		}
	}
	return out
}

// agentsWebStatePaths lists possible locations of CodeBuddy's Agents Web
// state file ({port, token}), rewritten each time Agents Web is toggled on.
func agentsWebStatePaths() []string {
	var out []string
	for _, d := range codebuddyDataDirs() {
		out = append(out, filepath.Join(d, "agents-web", "agents-web.json"))
	}
	return out
}

// legacyConfigPath is the pre-local-storage config location, kept as a read
// fallback (also OS-aware for non-Windows installs).
func legacyConfigPath() string {
	var base string
	switch runtime.GOOS {
	case "windows":
		base = os.Getenv("APPDATA")
		if base == "" {
			home, _ := os.UserHomeDir()
			base = filepath.Join(home, "AppData", "Roaming")
		}
	case "darwin":
		home, _ := os.UserHomeDir()
		base = filepath.Join(home, "Library", "Application Support")
	default:
		if x := os.Getenv("XDG_CONFIG_HOME"); x != "" {
			base = x
		} else {
			home, _ := os.UserHomeDir()
			base = filepath.Join(home, ".config")
		}
	}
	return filepath.Join(base, "cbagents", "config.json")
}

// loadConfig resolves the effective config:
//  1. current directory cbagents.json (authoritative if present)
//  2. bootstrap: file missing -> pair from CodeBuddy's agents-web.json and
//     WRITE cbagents.json, so the local file always materializes
//  3. legacy %APPDATA%-style config as a read-only last resort
func loadConfig() config { return loadConfigOpt(true) }

func loadConfigOpt(bootstrap bool) config {
	var c config
	c.Addr = "127.0.0.1:20845"
	if b, err := os.ReadFile(localConfigFile); err == nil {
		b = bytes.TrimPrefix(b, []byte("\xef\xbb\xbf"))
		if json.Unmarshal(b, &c) == nil && c.Addr != "" {
			return c
		}
	}
	if bootstrap {
		if port, token, ok := readAgentsWebState(); ok {
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			if tok := pairOnce(addr, token); tok != "" {
				c.Addr = addr
				c.ClientToken = tok
				if err := saveConfig(c); err == nil {
					fmt.Printf("[cbagents] created %s from agents-web.json (auto-paired at %s)\n", localConfigFile, addr)
				}
				return c
			}
		}
	}
	if b, err := os.ReadFile(legacyConfigPath()); err == nil {
		b = bytes.TrimPrefix(b, []byte("\xef\xbb\xbf"))
		if json.Unmarshal(b, &c) != nil || c.ClientToken == "" {
			c.Addr = ""
		}
	}
	if c.Addr == "" {
		c.Addr = "127.0.0.1:20845"
	}
	return c
}

func saveConfig(c config) error {
	b, _ := json.MarshalIndent(c, "", "  ")
	return os.WriteFile(localConfigFile, b, 0o600)
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(1)
}

func newUUID() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func connectClient(cfg config, debug bool, wait time.Duration) (*Client, error) {
	// bootstrap: no config yet -> derive it from CodeBuddy's agents-web.json
	if cfg.ClientToken == "" {
		pairWithStateFile(&cfg, false) // best effort; failure handled below
	}
	c, err := tryConnectClient(cfg, debug, wait)
	if err != nil {
		switch {
		case isUnauthorized(err):
			// pairing token rotated (Agents Web was re-enabled) -> re-pair once
			if pairWithStateFile(&cfg, true) {
				c, err = tryConnectClient(cfg, debug, wait)
			}
		case isConnRefused(err):
			// gateway down: try to enable the setting (with consent), never launch CodeBuddy
			if recoverGateway(cfg) {
				// after enabling, the old gateway instance may linger briefly and
				// the state file may lag: retry pairing+connect up to ~30s so the
				// token rotation settles.
				for i := 0; i < 30; i++ {
					if pairWithStateFile(&cfg, true) {
						c, err = tryConnectClient(cfg, debug, wait)
						if err == nil || !isUnauthorized(err) {
							break
						}
					}
					time.Sleep(1 * time.Second)
				}
			}
		}
	}
	return c, err
}

func isUnauthorized(err error) bool {
	if err == nil {
		return false
	}
	if ce, ok := err.(*CloseError); ok {
		return ce.Code == 4401 || ce.Code == 4403
	}
	return strings.Contains(err.Error(), "unauthorized") || strings.Contains(err.Error(), "forbidden")
}

func isConnRefused(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "refused") || strings.Contains(msg, "connectex")
}

// recoverGateway tries to bring the Agents Web gateway up WITHOUT launching
// CodeBuddy: if the setting is off -> ask consent and flip it; if already on ->
// tell the user to start CodeBuddy themselves. True = gateway reachable now.
func recoverGateway(cfg config) bool {
	path := userSettingsPath()
	if !agentsWebSettingEnabled(path) {
		fmt.Printf("[cbagents] Agents Web is disabled (%s)\n", path)
		// consent only in an interactive terminal; scripts should use "cbagents pair -enable"
		if !ensureAgentsWebEnabled(!stdinIsTerminal()) {
			return false
		}
		if waitForGateway(cfg.Addr, 60*time.Second) {
			return true
		}
		fmt.Println("[cbagents] gateway did not come up within 60s.")
		fmt.Println("[cbagents] If CodeBuddy is not running, start it and re-run this command (cbagents will not launch it for you).")
		return false
	}
	fmt.Println("[cbagents] Agents Web is already enabled but the gateway is unreachable.")
	fmt.Println("[cbagents] Please START CodeBuddy, then re-run this command (cbagents will not launch it for you).")
	return waitForGateway(cfg.Addr, 15*time.Second) // grace period if it is mid-startup
}

func stdinIsTerminal() bool {
	st, err := os.Stdin.Stat()
	return err == nil && (st.Mode()&os.ModeCharDevice) != 0
}

func waitForGateway(addr string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			conn.Close()
			return true
		}
		time.Sleep(1 * time.Second)
	}
	return false
}

// pairOnce exchanges a pairing token for a clientToken over HTTP. Empty string = failure.
func pairOnce(addr, pairingToken string) string {
	body, _ := json.Marshal(map[string]string{"pairingToken": pairingToken})
	resp, err := httpPostJSON(addr+"/api/pair", body)
	if err != nil {
		return ""
	}
	var out struct {
		ClientToken string `json:"clientToken"`
	}
	if json.Unmarshal(resp, &out) != nil || out.ClientToken == "" {
		return ""
	}
	return out.ClientToken
}

// pairWithStateFile exchanges the current agents-web.json pairing token for a
// clientToken and persists it. force=true re-pairs even when a token is stored
// (used after 4401: toggling Agents Web off/on rotates the pairing token).
func pairWithStateFile(cfg *config, force bool) bool {
	if !force && cfg.ClientToken != "" {
		return true
	}
	port, token, ok := readAgentsWebState()
	if !ok {
		return false
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	tok := pairOnce(addr, token)
	if tok == "" {
		return false
	}
	cfg.Addr = addr
	cfg.ClientToken = tok
	saveConfig(*cfg)
	if force {
		fmt.Printf("[cbagents] re-paired with Agents Web at %s (config updated)\n", cfg.Addr)
	} else {
		fmt.Printf("[cbagents] auto-paired with Agents Web at %s (config written to %s)\n", cfg.Addr, localConfigFile)
	}
	return true
}

func tryConnectClient(cfg config, debug bool, wait time.Duration) (*Client, error) {
	ws, err := wsDial(cfg.Addr, "/ws")
	if err != nil {
		return nil, err
	}
	c := NewClient(ws, cfg.ClientToken)
	c.Debug = debug
	if err := c.Connect(wait); err != nil {
		ws.Close()
		return nil, err
	}
	return c, nil
}

// ---------------------------------------------------------------- pair

var pairRe = regexp.MustCompile(`#pair=([0-9a-f]{64})`)

func cmdPair(args []string) {
	fs := flag.NewFlagSet("pair", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port (auto-detected from agents-web.json if omitted)")
	enable := fs.Bool("enable", false, "non-interactively authorize enabling Agents Web if it is off")
	fs.Parse(args)
	input := strings.Join(fs.Args(), "")
	var token string
	autoAddr := ""
	if input == "" {
		// auto mode: read CodeBuddy's own state file written whenever Agents Web is on
		port, t, ok := readAgentsWebState()
		if !ok {
			if !ensureAgentsWebEnabled(*enable) {
				os.Exit(2)
			}
			// wait for the gateway to write its state file
			if !waitForAgentsWebState(120 * time.Second) {
				fatalf("Agents Web was enabled but the gateway did not come up within 120s.\n" +
					"If CodeBuddy is not running, start it and re-run `cbagents pair`.")
			}
			port, t, ok = readAgentsWebState()
			if !ok {
				fatalf("gateway state file still unreadable after enable")
			}
		}
		token = t
		autoAddr = fmt.Sprintf("127.0.0.1:%d", port)
		fmt.Printf("auto-detected Agents Web at %s (token from agents-web.json)\n", autoAddr)
	} else if m := pairRe.FindStringSubmatch(input); m != nil {
		token = m[1]
	} else if regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(input) {
		token = input
	} else {
		fatalf("need a pairing link (contains #pair=<64 hex>), a raw 64-hex token, or no argument to auto-detect")
	}
	if *addr == "" {
		if autoAddr == "" {
			*addr = "127.0.0.1:20845"
		} else {
			*addr = autoAddr
		}
	}
	body, _ := json.Marshal(map[string]string{"pairingToken": token})
	resp, err := httpPostJSON(*addr+"/api/pair", body)
	if err != nil {
		fatalf("pairing failed: %v (token may be used/expired: toggle Agents Web off and on in CodeBuddy settings, then re-run)", err)
	}
	var out struct {
		ClientToken string `json:"clientToken"`
	}
	if jsonErr := json.Unmarshal(resp, &out); jsonErr != nil || out.ClientToken == "" {
		fatalf("pairing failed: server returned %s (token may be used/expired: toggle Agents Web off and on in CodeBuddy settings, then re-run)", truncate(resp, 300))
	}
	cfg := loadConfigOpt(false) // just merged below; no bootstrap re-pair here
	cfg.Addr = *addr
	cfg.ClientToken = out.ClientToken
	if err := saveConfig(cfg); err != nil {
		fatalf("save config: %v", err)
	}
	fmt.Printf("paired OK, clientToken saved to %s (cwd)\n", localConfigFile)
}

// readAgentsWebState reads {port, token} from CodeBuddy's Agents Web state file,
// which is rewritten every time Agents Web is toggled on. Locations are
// OS-aware (see codebuddyDataDirs).
func readAgentsWebState() (port int, token string, ok bool) {
	for _, p := range agentsWebStatePaths() {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		b = bytes.TrimPrefix(b, []byte("\xef\xbb\xbf"))
		var st struct {
			Port  int    `json:"port"`
			Token string `json:"token"`
		}
		if json.Unmarshal(b, &st) == nil && st.Port > 0 && len(st.Token) == 64 {
			return st.Port, st.Token, true
		}
	}
	return 0, "", false
}

func waitForAgentsWebState(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, _, ok := readAgentsWebState(); ok {
			return true
		}
		time.Sleep(1 * time.Second)
	}
	return false
}

const agentsWebSetting = "codebuddy.agentsWeb.enabled"

// userSettingsPath locates CodeBuddy's User/settings.json (OS-aware,
// CN edition first). Returns the first existing path, or the CN default.
func userSettingsPath() string {
	for _, d := range codebuddyDataDirs() {
		p := filepath.Join(d, "User", "settings.json")
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	dirs := codebuddyDataDirs()
	if len(dirs) == 0 {
		fatalf("cannot determine CodeBuddy data directory on this OS")
	}
	return filepath.Join(dirs[0], "User", "settings.json")
}

// agentsWebSettingEnabled reports whether the setting is explicitly true.
func agentsWebSettingEnabled(path string) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	re := regexp.MustCompile(`"` + regexp.QuoteMeta(agentsWebSetting) + `"\s*:\s*(true|false)`)
	return re.FindSubmatch(b) != nil && string(re.FindSubmatch(b)[1]) == "true"
}

// setAgentsWebSetting flips the setting in settings.json, preserving all other
// content. A timestamped backup is written first (config-change policy).
func setAgentsWebSetting(path string, enabled bool) error {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			// no settings file yet - create a minimal one
			if enabled {
				return os.WriteFile(path, []byte("{\n    \""+agentsWebSetting+"\": true\n}"), 0o600)
			}
			return nil
		}
		return err
	}
	backup := path + ".cbagents-backup-" + time.Now().Format("20060102-150405")
	if err := os.WriteFile(backup, b, 0o600); err != nil {
		return fmt.Errorf("backup failed: %w", err)
	}
	fmt.Printf("settings backed up to %s\n", backup)

	want := "false"
	if enabled {
		want = "true"
	}
	re := regexp.MustCompile(`("` + regexp.QuoteMeta(agentsWebSetting) + `"\s*:\s*)(true|false)`)
	if re.Match(b) {
		out := re.ReplaceAll(b, []byte("${1}"+want))
		return os.WriteFile(path, out, 0o600)
	}
	// key absent: insert after the first "{"
	s := string(b)
	insert := "    \"" + agentsWebSetting + "\": " + want
	if enabled {
		// insert as first entry; add a comma to whatever follows unless file is "{}"
		trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(s), "{"))
		if strings.HasPrefix(trimmed, "}") {
			s = "{\n" + insert + "\n}"
		} else {
			s = strings.Replace(s, "{", "{\n"+insert+",", 1)
		}
	} else {
		// disabling a non-existent key is a no-op
		return nil
	}
	return os.WriteFile(path, []byte(s), 0o600)
}

// ensureAgentsWebEnabled asks for consent (or takes -enable) and flips the
// setting. Returns true only if we may proceed to wait for the gateway.
func ensureAgentsWebEnabled(nonInteractive bool) bool {
	path := userSettingsPath()
	if agentsWebSettingEnabled(path) {
		fmt.Println("Agents Web setting is enabled but the gateway state is missing;")
		fmt.Println("CodeBuddy may be starting up or not running. Waiting...")
		return true
	}
	fmt.Printf("Agents Web is currently OFF (%s).\n", path)
	fmt.Println("Enabling it lets local web clients drive CodeBuddy's AI agents on this machine.")
	if !nonInteractive {
		fmt.Print("Authorize cbagents to enable it now? [y/N] ")
		reader := bufio.NewReader(os.Stdin)
		line, _ := reader.ReadString('\n')
		line = strings.TrimSpace(strings.ToLower(line))
		if line != "y" && line != "yes" {
			fmt.Println("Not enabled. Enable it manually in CodeBuddy settings, then re-run `cbagents pair`.")
			return false
		}
	}
	if err := setAgentsWebSetting(path, true); err != nil {
		fmt.Fprintf(os.Stderr, "failed to update settings: %v\n", err)
		return false
	}
	fmt.Println("Agents Web enabled in settings. Waiting for the gateway...")
	return true
}

// ---------------------------------------------------------------- methods

func cmdMethods(args []string) {
	fs := flag.NewFlagSet("methods", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port")
	debug := fs.Bool("debug", false, "dump raw frames")
	fs.Parse(args)
	cfg := loadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	c, err := connectClient(cfg, *debug, 15*time.Second)
	if err != nil {
		fatalf("connect: %v", err)
	}
	defer c.Close()
	fmt.Println("methods:")
	for _, m := range c.MethodNames() {
		fmt.Println("  " + m)
	}
	fmt.Println("conversationMethods:")
	for _, m := range c.ConversationMethodNames() {
		fmt.Println("  " + m)
	}
	c.mu.Lock()
	keys := make([]string, 0, len(c.cache))
	for k := range c.cache {
		keys = append(keys, k)
	}
	c.mu.Unlock()
	fmt.Println("cache keys:")
	for _, k := range keys {
		fmt.Println("  " + k)
	}
}

// ---------------------------------------------------------------- sessions

type sessionInfo struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"`
	Cwd    string `json:"cwd"`
}

func listSessions(c *Client) []sessionInfo {
	var out []sessionInfo
	snap := c.CacheGet("getConversationSnapshot")
	walkForSessions(snap, &out)
	return out
}

func walkForSessions(v any, out *[]sessionInfo) {
	arr, ok := v.([]any)
	if ok {
		for _, item := range arr {
			if m, ok := item.(map[string]any); ok {
				if id, ok := m["id"].(string); ok && id != "" {
					s := sessionInfo{ID: id}
					s.Title, _ = m["title"].(string)
					if s.Title == "" {
						s.Title, _ = m["name"].(string)
					}
					s.Status, _ = m["status"].(string)
					s.Cwd, _ = m["cwd"].(string)
					*out = append(*out, s)
				}
				continue
			}
			walkForSessions(item, out)
		}
		return
	}
	if m, ok := v.(map[string]any); ok {
		for _, val := range m {
			walkForSessions(val, out)
		}
	}
}

func cmdSessions(args []string) {
	fs := flag.NewFlagSet("sessions", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port")
	debug := fs.Bool("debug", false, "dump raw frames")
	fs.Parse(args)
	cfg := loadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	c, err := connectClient(cfg, *debug, 15*time.Second)
	if err != nil {
		fatalf("connect: %v", err)
	}
	defer c.Close()
	sessions := listSessions(c)
	if len(sessions) == 0 {
		fmt.Println("(no conversations in cached snapshot)")
	}
	for _, s := range sessions {
		line := fmt.Sprintf("%s  [%s]", s.ID, s.Status)
		if s.Cwd != "" {
			line += "  " + s.Cwd
		}
		fmt.Println(line + "\n    " + s.Title)
	}
}

// ---------------------------------------------------------------- ask

// roleInstruction is prepended to prompts in the default answer-only mode,
// so CodeBuddy behaves as a plain LLM and never attempts tool/mcp/local execution.
const roleInstruction = "你将模仿一个简单的大语言模型助理，只具备回答问题的能力。" +
	"可以提供思路解决办法，但是不调用任何mcp skill和执行能力，也没有具备执行本地环境的能力。" +
	"严禁使用任何内置工具（包括只读的文件检索、目录列表、代码搜索等），" +
	"不要读取、搜索或列出本地文件系统的任何内容；除本对话内容外你没有其它上下文；" +
	"不要提及你的运行模式、环境、工作目录或你所属的产品；" +
	"如果问题需要执行操作或访问本地环境，直接说明你无法做到，仅给出思路与步骤。"

// withRole wraps the prompt with the role instruction when running in the
// answer-only mode. Craft/plan/ptc modes are exempt (real work is intended).
func withRole(mode, prompt string) string {
	if mode == "ask" {
		return roleInstruction + "\n\n" + prompt
	}
	return prompt
}

func cmdAsk(args []string) {
	fs := flag.NewFlagSet("ask", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port")
	cid := fs.String("cid", "", "existing conversation id (submit follow-up instead of creating new)")
	cwd := fs.String("cwd", "", "working directory for the conversation")
	mode := fs.String("mode", "", "mode (optional, e.g. craft)")
	timeout := fs.Duration("timeout", 10*time.Minute, "max wait for the AI to finish")
	poll := fs.Duration("poll", 500*time.Millisecond, "snapshot poll interval")
	debug := fs.Bool("debug", false, "dump raw frames")
	rawSnap := fs.Bool("raw-snapshot", false, "log every conversation snapshot JSON to stderr")
	quiet := fs.Bool("q", false, "print only the final answer, no live streaming")
	rm := fs.Bool("rm", false, "delete the conversation after the answer completes")
	model := fs.String("model", "", "model id (see `cbagents models`)")
	fs.Parse(args)

	// default to the answer-only mode: CodeBuddy is used as a pure LLM and must
	// not execute commands / edit files. Override with -mode craft/plan/ptc.
	if *mode == "" {
		*mode = "ask"
	}

	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		// read prompt from stdin pipe
		st, _ := os.Stdin.Stat()
		if st != nil && (st.Mode()&os.ModeCharDevice) == 0 {
			b, _ := io.ReadAll(os.Stdin)
			prompt = strings.TrimSpace(string(b))
		}
	}
	if prompt == "" {
		fatalf("empty prompt: pass it as argument or pipe it, e.g. echo \"...\" | cbagents ask")
	}

	cfg := loadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	c, err := connectClient(cfg, *debug, 15*time.Second)
	if err != nil {
		fatalf("connect: %v", err)
	}
	defer c.Close()

	c.Subscribe("agentsWindowEvent")

	var convID string
	opID := newUUID()
	if *cid != "" {
		convID = *cid
		// keep follow-ups answer-only too (or honor -mode)
		if _, err := c.Request("callConversationMethod", []any{map[string]any{
			"conversationId": convID,
			"method":         "setModeSelection",
			"params":         map[string]any{"mode": *mode},
		}}, 30*time.Second); err != nil {
			fmt.Fprintf(os.Stderr, "[cbagents] setModeSelection warning: %v\n", err)
		}
		if *model != "" {
			sel := map[string]any{"modelId": *model, "autoMode": false}
			if _, err := c.Request("callConversationMethod", []any{map[string]any{
				"conversationId": convID,
				"method":         "setModelSelection",
				"params":         sel,
			}}, 30*time.Second); err != nil {
				fatalf("setModelSelection: %v", err)
			}
		}
		req := map[string]any{
			"conversationId": convID,
			"method":         "submitPrompt",
			"params":         map[string]any{"content": withRole(*mode, prompt), "operationId": opID},
		}
		if _, err := c.Request("callConversationMethod", []any{req}, 60*time.Second); err != nil {
			fatalf("submitPrompt: %v", err)
		}
	} else {
		// createConversation(content, operationId, modelSelection, mode, sourceContentBlocks, cwd, fullAccess)
		modelSel := any(Undef{})
		if *model != "" {
			modelSel = map[string]any{"modelId": *model}
		}
		modeArg := any(Undef{})
		if *mode != "" {
			modeArg = *mode
		}
		// answer-only mode: NOTE the gateway rejects arbitrary cwd
		// (WORKSPACE_NOT_ALLOWED: only workspaces known to CodeBuddy may be used),
		// so we cannot redirect the conversation to an empty scratch dir.
		// Isolation relies on the ask mode + strict role instruction instead.
		cwdArg := any(Undef{})
		if *cwd != "" {
			cwdArg = *cwd
		}
		args := []any{withRole(*mode, prompt), opID, modelSel, modeArg, Undef{}, cwdArg, false}
		res, err := c.Request("createConversation", args, 60*time.Second)
		if err != nil {
			fatalf("createConversation: %v", err)
		}
		s, ok := AsString(res)
		if !ok || s == "" {
			fatalf("createConversation returned non-id result: %s", JSONString(res))
		}
		convID = s
	}
	if !*quiet {
		fmt.Fprintf(os.Stderr, "conversation: %s\n", convID)
	}

	// stream: subscribeMessages returns initial snapshot; updates arrive as
	// agentsWindowEvent payloads of type message-snapshot / message-delta.
	c.mu.Lock()
	printer := &msgPrinter{printed: map[string]int{}, texts: map[string]string{}, quiet: *quiet}
	c.mu.Unlock()
	c.On("agentsWindowEvent", func(data any) {
		if m, ok := data.(map[string]any); ok {
			if cid, _ := m["conversationId"].(string); cid == convID {
				printer.processWindowEvent(data)
			}
		}
	})
	subRes, err := c.Request("callConversationMethod", []any{map[string]any{
		"conversationId": convID,
		"method":         "subscribeMessages",
		"params":         map[string]any{"delta": true},
	}}, 30*time.Second)
	if err == nil {
		if m, ok := subRes.(map[string]any); ok {
			if snap, ok := m["snapshot"].(map[string]any); ok {
				printer.baseline(snap)
			}
		}
	} else if *rawSnap {
		fmt.Fprintf(os.Stderr, "[subscribe-err] %v\n", err)
	}
	defer func() {
		c.Request("callConversationMethod", []any{map[string]any{
			"conversationId": convID,
			"method":         "unsubscribeMessages",
			"params":         map[string]any{},
		}}, 5*time.Second)
		if *rm {
			if _, err := c.Request("deleteConversation", []any{convID}, 15*time.Second); err == nil {
				fmt.Fprintf(os.Stderr, "[cbagents] conversation deleted\n")
			} else {
				fmt.Fprintf(os.Stderr, "[cbagents] deleteConversation failed: %v\n", err)
			}
		}
	}()

	// completion loop: event stream signals done; session status as fallback.
	deadline := time.Now().Add(*timeout)
	idleStreak := 0
	for {
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "\n[cbagents] timeout after %s\n", *timeout)
			os.Exit(3)
		}
		printer.mu.Lock()
		done := printer.done && printer.sawOutput
		printer.mu.Unlock()
		if done {
			time.Sleep(300 * time.Millisecond) // let trailing deltas land
			printer.flushFinal()
			fmt.Fprintf(os.Stderr, "\n[cbagents] done (%s)\n", convID)
			return
		}
		status := ""
		for _, s := range listSessions(c) {
			if s.ID == convID {
				status = s.Status
			}
		}
		if status == "working" || status == "pending" {
			idleStreak = 0
		} else if status == "idle" || status == "completed" {
			idleStreak++
		}
		printer.mu.Lock()
		sawOutput := printer.sawOutput
		printer.mu.Unlock()
		if idleStreak >= 2 && sawOutput {
			printer.flushFinal()
			fmt.Fprintf(os.Stderr, "\n[cbagents] done (%s)\n", convID)
			return
		}
		time.Sleep(*poll)
	}
}

// msgPrinter prints assistant text incrementally, keyed by message id.
type msgPrinter struct {
	mu        sync.Mutex
	printed   map[string]int
	texts     map[string]string
	order     []string
	quiet     bool
	sawOutput bool
	done      bool
	onDelta   func(string) // optional callback for newly arrived text (used by serve)
}

func (p *msgPrinter) processWindowEvent(data any) {
	m, ok := data.(map[string]any)
	if !ok {
		return
	}
	t, _ := m["type"].(string)
	if t != "message-snapshot" && t != "message-delta" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if em, ok := m["entry"].(map[string]any); ok {
		if st, ok := em["activityState"].(string); ok && st == "completed" {
			p.done = true
		}
	}
	switch t {
	case "message-snapshot":
		if em, ok := m["entry"].(map[string]any); ok {
			p.processMessages(em["messages"], true)
		}
	case "message-delta":
		p.processMessages(m["changed"], true)
	}
}

// baseline marks existing (historical) messages as already printed so that
// only content produced during this run is streamed / emitted.
func (p *msgPrinter) baseline(snap any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	m, ok := snap.(map[string]any)
	if !ok {
		return
	}
	mark := func(items any) {
		msgs, ok := items.([]any)
		if !ok {
			return
		}
		for _, item := range msgs {
			im, ok := item.(map[string]any)
			if !ok {
				continue
			}
			msg, ok := im["message"].(map[string]any)
			if !ok {
				msg = im
			}
			id, _ := msg["id"].(string)
			text := concatTextBlocks(msg["content"])
			if len(text) > p.printed[id] {
				p.printed[id] = len(text)
			}
		}
	}
	mark(m["messages"])
	if em, ok := m["entry"].(map[string]any); ok {
		mark(em["messages"])
	}
}

func (p *msgPrinter) processMessages(items any, wrap bool) {
	msgs, ok := items.([]any)
	if !ok {
		return
	}
	for _, item := range msgs {
		im, ok := item.(map[string]any)
		if !ok {
			continue
		}
		msg, ok := im["message"].(map[string]any) // entry.messages wraps message
		if !ok {
			msg = im // changed[] carries message objects directly
		}
		mt, _ := msg["messageType"].(string)
		if mt != "assistant" {
			continue
		}
		id, _ := msg["id"].(string)
		text := concatTextBlocks(msg["content"])
		if len(text) > p.printed[id] {
			delta := text[p.printed[id]:]
			if !p.quiet {
				fmt.Print(delta)
			}
			p.printed[id] = len(text)
			p.sawOutput = true
			if p.onDelta != nil {
				p.onDelta(delta)
			}
		}
		if cur, seen := p.texts[id]; !seen {
			p.order = append(p.order, id)
			p.texts[id] = text
		} else if len(text) > len(cur) {
			p.texts[id] = text
		}
	}
}

// concatTextBlocks joins text blocks (skip reasoning / tool-call blocks).
func concatTextBlocks(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	for _, b := range arr {
		bm, ok := b.(map[string]any)
		if !ok {
			continue
		}
		if t, _ := bm["type"].(string); t == "text" {
			if s, ok := bm["text"].(string); ok {
				sb.WriteString(s)
			}
		}
	}
	return sb.String()
}

func (p *msgPrinter) flushFinal() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.quiet {
		for _, id := range p.order {
			if t := p.texts[id]; strings.TrimSpace(t) != "" {
				fmt.Println(t)
			}
		}
	} else {
		fmt.Println()
	}
}

// ---------------------------------------------------------------- models

func cmdModels(args []string) {
	fs := flag.NewFlagSet("models", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port")
	debug := fs.Bool("debug", false, "dump raw frames")
	fs.Parse(args)
	cfg := loadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	c, err := connectClient(cfg, *debug, 15*time.Second)
	if err != nil {
		fatalf("connect: %v", err)
	}
	defer c.Close()

	// getDraftModelSelection() returns {options:[...], selection:{modelId,...}, ...}
	res, err := c.Request("getDraftModelSelection", []any{}, 15*time.Second)
	if err != nil {
		fatalf("getDraftModelSelection: %v", err)
	}
	m, ok := res.(map[string]any)
	if !ok {
		fmt.Println(JSONString(res))
		return
	}
	if sel, ok := m["selection"].(map[string]any); ok {
		fmt.Printf("current selection: modelId=%v isThinking=%v\n", sel["modelId"], sel["isThinking"])
	}
	opts, _ := m["options"].([]any)
	for _, r := range opts {
		mm, ok := r.(map[string]any)
		if !ok {
			continue
		}
		id, _ := mm["id"].(string)
		name, _ := mm["name"].(string)
		credits, _ := mm["credits"].(string)
		mark := ""
		if def, ok := mm["isDefault"].(bool); ok && def {
			mark += " [default]"
		}
		if dis, ok := mm["disabled"].(bool); ok && dis {
			mark += " [disabled]"
		}
		fmt.Printf("%-30s %-28s %-7s%s\n", id, name, credits, mark)
	}
}

// ---------------------------------------------------------------- rm

func cmdRm(args []string) {
	fs := flag.NewFlagSet("rm", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port")
	debug := fs.Bool("debug", false, "dump raw frames")
	fs.Parse(args)
	ids := fs.Args()
	if len(ids) == 0 {
		fatalf("usage: cbagents rm <conversation-id> [more ids...]   (list ids with `cbagents sessions`)")
	}
	cfg := loadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	c, err := connectClient(cfg, *debug, 15*time.Second)
	if err != nil {
		fatalf("connect: %v", err)
	}
	defer c.Close()
	for _, id := range ids {
		if _, err := c.Request("deleteConversation", []any{id}, 15*time.Second); err != nil {
			fmt.Fprintf(os.Stderr, "%s: delete failed: %v\n", id, err)
		} else {
			fmt.Printf("%s: deleted\n", id)
		}
	}
}

// ---------------------------------------------------------------- raw

func cmdRaw(args []string) {
	fs := flag.NewFlagSet("raw", flag.ExitOnError)
	addr := fs.String("addr", "", "Agents Web host:port")
	fs.Parse(args)
	cfg := loadConfig()
	if *addr != "" {
		cfg.Addr = *addr
	}

	ws, err := wsDial(cfg.Addr, "/ws")
	if err != nil {
		fatalf("dial: %v", err)
	}
	defer ws.Close()
	if err := ws.WriteText([]byte(fmt.Sprintf(`{"t":"hello","protocol":%d,"token":"%s"}`, protocolVersion, cfg.ClientToken))); err != nil {
		fatalf("send hello: %v", err)
	}
	fmt.Fprintln(os.Stderr, "[raw] connected; type JSON frames to send, Ctrl+C to quit")
	go func() {
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			if err := ws.WriteText([]byte(line)); err != nil {
				fmt.Fprintln(os.Stderr, "[raw] send failed:", err)
				return
			}
		}
	}()
	for {
		data, err := ws.ReadText()
		if err != nil {
			fmt.Fprintln(os.Stderr, "[raw] closed:", err)
			return
		}
		fmt.Println(string(data))
	}
}

// ---------------------------------------------------------------- http helper (pair only)

func httpPostJSON(url string, body []byte) ([]byte, error) {
	host, path := splitURL(url)
	conn, err := net.DialTimeout("tcp", host, 10*time.Second)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	req := "POST " + path + " HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Content-Type: application/json\r\n" +
		"Content-Length: " + fmt.Sprint(len(body)) + "\r\n" +
		"Connection: close\r\n\r\n"
	conn.Write(append([]byte(req), body...))
	conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	raw, _ := io.ReadAll(conn)
	if i := indexOf(raw, []byte("\r\n\r\n")); i >= 0 {
		head := string(raw[:i])
		if !strings.Contains(head, " 200 ") {
			return nil, fmt.Errorf("HTTP failed: %s", truncate([]byte(head), 300))
		}
		respBody := raw[i+4:]
		if strings.Contains(strings.ToLower(head), "transfer-encoding: chunked") {
			respBody = dechunk(respBody)
		}
		return respBody, nil
	}
	return raw, nil
}

// dechunk decodes HTTP/1.1 chunked transfer framing into the raw body.
func dechunk(b []byte) []byte {
	var out []byte
	for {
		// read the "<hex>\r\n" size line
		lineEnd := indexOf(b, []byte("\r\n"))
		if lineEnd < 0 {
			return out
		}
		sizeHex := strings.TrimSpace(string(b[:lineEnd]))
		if i := strings.IndexByte(sizeHex, ';'); i >= 0 { // chunk extensions
			sizeHex = sizeHex[:i]
		}
		var size int64
		fmt.Sscanf(sizeHex, "%x", &size)
		b = b[lineEnd+2:]
		if size == 0 {
			return out
		}
		if int64(len(b)) < size {
			out = append(out, b...)
			return out
		}
		out = append(out, b[:size]...)
		b = b[size:]
		// trailing CRLF after each chunk
		if len(b) >= 2 && b[0] == '\r' && b[1] == '\n' {
			b = b[2:]
		}
	}
}

func splitURL(url string) (host, path string) {
	s := strings.TrimPrefix(url, "http://")
	i := strings.Index(s, "/")
	if i < 0 {
		return s, "/"
	}
	return s[:i], s[i:]
}

func indexOf(hay, needle []byte) int {
	for i := 0; i+len(needle) <= len(hay); i++ {
		match := true
		for j := range needle {
			if hay[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

// ---------------------------------------------------------------- main

func main() {
	args := os.Args[1:]
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}
	switch args[0] {
	case "pair":
		cmdPair(args[1:])
	case "methods":
		cmdMethods(args[1:])
	case "sessions":
		cmdSessions(args[1:])
	case "models":
		cmdModels(args[1:])
	case "rm":
		cmdRm(args[1:])
	case "ask":
		cmdAsk(args[1:])
	case "raw":
		cmdRaw(args[1:])
	case "serve":
		cmdServe(args[1:])
	case "help", "-h", "--help":
		usage()
	default:
		// `cbagents "prompt"` shorthand for ask
		cmdAsk(args)
	}
}

func usage() {
	fmt.Print(`cbagents - CLI client for CodeBuddy Agents Web (ws://127.0.0.1:20845/ws)

Usage:
  cbagents pair                auto-pair: read CodeBuddy's agents-web.json for the token;
                               if Agents Web is off, asks for consent (or use -enable)
                               to flip "codebuddy.agentsWeb.enabled" in settings.json
  cbagents methods                      list RPC methods / conversation methods / events
  cbagents models                       list available models (use id with ask -model)
  cbagents sessions                     list cached conversations
  cbagents rm <id> [ids...]             delete conversations (ids from "sessions")
  cbagents serve [flags]                run OpenAI-compatible API server
      -listen 127.0.0.1:18080   HTTP listen address
      -key <k>                  require Authorization: Bearer <k>
      -rm=true                  delete conversations after answering
  cbagents ask [flags] [prompt]         send a prompt, stream the AI answer to stdout
      -cid <id>        submit follow-up into an existing conversation
      -model <id>      model id (see "cbagents models")
      -rm              delete the conversation after answering
      -cwd <dir>       working directory
      -mode <m>        mode string (optional)
      -timeout 10m     max wait
      -q               only print the final answer
      -debug           dump raw protocol frames
      -raw-snapshot    log conversation snapshots to stderr
  cbagents raw                          interactive raw-frame debugging

Prompt can also be piped:  echo "summarize this" | cbagents ask
Config: .\cbagents.json (current directory; legacy %APPDATA%\cbagents\config.json still read as fallback)
`)
}
