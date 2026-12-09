// OpenAI-compatible HTTP API served on top of the Agents Web channel.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type serveOptions struct {
	listen     string
	cbAddr     string
	apiKey     string
	rm         bool
	timeout    time.Duration
	maxHistory int
	mode       string
}

type oaMessage struct {
	Role    string      `json:"role"`
	Content interface{} `json:"content"` // string or [{type:"text",text:"..."}] array
}

type oaChatRequest struct {
	Model    string      `json:"model"`
	Messages []oaMessage `json:"messages"`
	Stream   bool        `json:"stream"`
}

func (m *oaMessage) text() string {
	if s, ok := m.Content.(string); ok {
		return s
	}
	if arr, ok := m.Content.([]interface{}); ok {
		var sb strings.Builder
		for _, p := range arr {
			if pm, ok := p.(map[string]interface{}); ok {
				if pm["type"] == "text" {
					if t, ok := pm["text"].(string); ok {
						sb.WriteString(t)
					}
				}
			}
		}
		return sb.String()
	}
	b, _ := json.Marshal(m.Content)
	return string(b)
}

// buildPrompt turns an OpenAI message list into a single fresh-conversation prompt.
func buildPrompt(msgs []oaMessage, maxHistory int) string {
	if maxHistory > 0 && len(msgs) > maxHistory {
		msgs = msgs[len(msgs)-maxHistory:]
	}
	var sb strings.Builder
	for _, m := range msgs {
		t := strings.TrimSpace(m.text())
		if t == "" {
			continue
		}
		switch strings.ToLower(m.Role) {
		case "system", "developer":
			sb.WriteString("[系统指令]\n" + t + "\n\n")
		case "assistant":
			sb.WriteString("[你之前的回答]\n" + t + "\n\n")
		default:
			sb.WriteString("[用户]\n" + t + "\n\n")
		}
	}
	sb.WriteString("请直接回答最后一条用户消息。")
	return sb.String()
}

func cmdServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	opts := serveOptions{}
	fs.StringVar(&opts.listen, "listen", ":18080", "HTTP listen address (default all interfaces, like filecenter)")
	fs.StringVar(&opts.cbAddr, "addr", "", "Agents Web host:port")
	fs.StringVar(&opts.apiKey, "key", "", "require Authorization: Bearer <key> if set")
	fs.BoolVar(&opts.rm, "rm", true, "delete conversations after answering")
	fs.DurationVar(&opts.timeout, "timeout", 10*time.Minute, "max wait per completion")
	fs.IntVar(&opts.maxHistory, "max-history", 20, "max messages kept from the OpenAI history")
	fs.StringVar(&opts.mode, "mode", "ask", "conversation mode: ask (answer-only, default) / craft / plan / ptc")
	fs.Parse(args)

	cfg := loadConfig()
	if opts.cbAddr != "" {
		cfg.Addr = opts.cbAddr
	}
	if !pairWithStateFile(&cfg, false) && cfg.ClientToken == "" {
		fatalf("no clientToken stored; run `cbagents pair` first (or enable Agents Web so it can auto-pair)")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r, opts.apiKey) {
			return
		}
		writeJSON(w, listModels(cfg))
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r, opts.apiKey) {
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var req oaChatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeOAError(w, http.StatusBadRequest, "invalid_json", err.Error())
			return
		}
		if len(req.Messages) == 0 {
			writeOAError(w, http.StatusBadRequest, "no_messages", "messages is required")
			return
		}
		handleCompletion(w, r, cfg, opts, req)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			w.Write([]byte("cbagents serve — OpenAI-compatible endpoint: POST /v1/chat/completions\n"))
			return
		}
		http.NotFound(w, r)
	})

	ln, err := net.Listen("tcp", opts.listen)
	if err != nil {
		fatalf("listen %s: %v", opts.listen, err)
	}
	fmt.Fprintf(os.Stderr, "[cbagents] serve listening on http://%s  (POST /v1/chat/completions, model: codebuddy-agents)\n", ln.Addr().String())
	// non-loopback bind without auth = anyone on the network can drive the AI
	if opts.apiKey == "" && isNonLoopback(ln.Addr()) {
		fmt.Fprintf(os.Stderr, "[cbagents] WARNING: listening on a non-loopback address WITHOUT -key.\n"+
			"           Anyone on your network can call this API and drive CodeBuddy agents (file ops, shell).\n"+
			"           Start with -key <secret> to require Authorization: Bearer <secret>.\n")
	}
	if err := http.Serve(ln, mux); err != nil {
		fatalf("serve: %v", err)
	}
}

// listModels returns the real model catalog from CodeBuddy (cached 5 minutes).
func listModels(cfg config) map[string]interface{} {
	modelsCacheMu.Lock()
	defer modelsCacheMu.Unlock()
	if modelsCache != nil && time.Since(modelsCacheAt) < 5*time.Minute {
		return modelsCache
	}
	var data []map[string]interface{}
	if c, err := connectClient(cfg, false, 15*time.Second); err == nil {
		defer c.Close()
		if res, err := c.Request("getDraftModelSelection", []any{}, 15*time.Second); err == nil {
			if m, ok := res.(map[string]any); ok {
				if opts, ok := m["options"].([]any); ok {
					for _, r := range opts {
						mm, ok := r.(map[string]any)
						if !ok {
							continue
						}
						id, _ := mm["id"].(string)
						if id == "" {
							continue
						}
						if dis, ok := mm["disabled"].(bool); ok && dis {
							continue
						}
						data = append(data, map[string]interface{}{
							"id":       id,
							"object":   "model",
							"owned_by": "codebuddy",
						})
					}
				}
			}
		}
	}
	if data == nil {
		// catalog unavailable: fall back to the default alias so clients can still work
		data = []map[string]interface{}{
			{"id": "codebuddy-agents", "object": "model", "owned_by": "codebuddy"},
		}
	}
	modelsCache = map[string]interface{}{"object": "list", "data": data}
	modelsCacheAt = time.Now()
	return modelsCache
}

var (
	modelsCacheMu sync.Mutex
	modelsCache   map[string]interface{}
	modelsCacheAt time.Time
)

func handleCompletion(w http.ResponseWriter, r *http.Request, cfg config, opts serveOptions, req oaChatRequest) {
	c, err := connectClient(cfg, false, 15*time.Second)
	if err != nil {
		writeOAError(w, http.StatusBadGateway, "upstream_connect", err.Error())
		return
	}
	defer c.Close()

	c.Subscribe("agentsWindowEvent")
	convID := ""
	// OpenAI model field maps to CodeBuddy modelId (default alias = whatever host default is)
	modelSel := any(Undef{})
	if req.Model != "" && req.Model != "codebuddy-agents" {
		modelSel = map[string]any{"modelId": req.Model}
	}
	// NOTE the gateway rejects arbitrary cwd (WORKSPACE_NOT_ALLOWED), so cwd
	// isolation is not possible; isolation relies on ask mode + role instruction.
	res, err := c.Request("createConversation", []any{
		withRole(opts.mode, buildPrompt(req.Messages, opts.maxHistory)), newUUID(), modelSel, opts.mode, Undef{}, Undef{}, false,
	}, 60*time.Second)
	if err != nil {
		writeOAError(w, http.StatusBadGateway, "create_conversation", err.Error())
		return
	}
	convID, _ = AsString(res)
	if convID == "" {
		writeOAError(w, http.StatusBadGateway, "create_conversation", "no conversation id returned")
		return
	}
	defer func() {
		c.Request("callConversationMethod", []any{map[string]any{
			"conversationId": convID,
			"method":         "unsubscribeMessages",
			"params":         map[string]any{},
		}}, 5*time.Second)
		if opts.rm {
			if _, err := c.Request("deleteConversation", []any{convID}, 15*time.Second); err != nil {
				log.Printf("[cbagents] deleteConversation %s failed: %v", convID, err)
			}
		}
	}()

	stream := req.Stream
	printer := &msgPrinter{printed: map[string]int{}, texts: map[string]string{}, quiet: true}
	mu := &printer.mu // printer methods already lock mu; we use it for full/done reads

	var wlock sync.Mutex
	writeSSE := func(v interface{}) bool {
		wlock.Lock()
		defer wlock.Unlock()
		b, _ := json.Marshal(v)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		return true
	}

	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	} else {
		w.Header().Set("Content-Type", "application/json")
	}

	clientGone := r.Context().Done()
	var streamMu sync.Mutex
	streamClosed := false
	printer.onDelta = func(delta string) {
		if !stream || delta == "" {
			return
		}
		streamMu.Lock()
		if streamClosed {
			streamMu.Unlock()
			return
		}
		streamMu.Unlock()
		select {
		case <-clientGone:
			return
		default:
		}
		chunk := oaChunk(req.Model, oaDelta{Content: delta}, nil)
		if !writeSSE(chunk) {
			streamMu.Lock()
			streamClosed = true
			streamMu.Unlock()
		}
	}

	c.On("agentsWindowEvent", func(data any) {
		if m, ok := data.(map[string]any); ok {
			if cid, _ := m["conversationId"].(string); cid == convID {
				printer.processWindowEvent(m)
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
	}

	// wait for completion
	deadline := time.Now().Add(opts.timeout)
	idleStreak := 0
	for {
		select {
		case <-clientGone:
			return
		default:
		}
		if time.Now().After(deadline) {
			log.Printf("[cbagents] completion timeout conv=%s", convID)
			return
		}
		mu.Lock()
		done := printer.done && printer.sawOutput
		mu.Unlock()
		if done {
			break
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
		mu.Lock()
		saw := printer.sawOutput
		mu.Unlock()
		if idleStreak >= 2 && saw {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	mu.Lock()
	full := ""
	for _, id := range printer.order {
		full += printer.texts[id]
	}
	mu.Unlock()

	if stream {
		finish := "stop"
		writeSSE(oaChunk(req.Model, oaDelta{}, &finish))
		wlock.Lock()
		fmt.Fprint(w, "data: [DONE]\n\n")
		wlock.Unlock()
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		return
	}
	writeJSON(w, oaFinal(req.Model, full))
}

// ---- OpenAI response shapes ----

type oaDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

func oaChunk(model string, delta oaDelta, finish *string) map[string]interface{} {
	return map[string]interface{}{
		"id":      "chatcmpl-" + newUUID(),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]interface{}{
			{
				"index":         0,
				"delta":         delta,
				"finish_reason": finish,
			},
		},
	}
}

func oaFinal(model, content string) map[string]interface{} {
	return map[string]interface{}{
		"id":      "chatcmpl-" + newUUID(),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]interface{}{
			{
				"index":         0,
				"message":       map[string]interface{}{"role": "assistant", "content": content},
				"finish_reason": "stop",
			},
		},
		"usage": map[string]interface{}{
			"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
		},
	}
}

// isNonLoopback reports whether the listener address is reachable from
// outside the machine (0.0.0.0 / :: wildcards and LAN IPs).
func isNonLoopback(a net.Addr) bool {
	host, _, err := net.SplitHostPort(a.String())
	if err != nil {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return true
	}
	return !ip.IsLoopback()
}

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func writeOAError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"error": map[string]interface{}{"message": msg, "type": code, "code": code},
	})
}

func checkAuth(w http.ResponseWriter, r *http.Request, apiKey string) bool {
	if apiKey == "" {
		return true
	}
	if r.Header.Get("Authorization") == "Bearer "+apiKey {
		return true
	}
	writeOAError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid Authorization: Bearer <key>")
	return false
}
