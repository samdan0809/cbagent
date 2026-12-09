// Agents Web channel client: hello/welcome, request/response RPC,
// event subscription, cache frames. Mirrors the browser entry JS protocol.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

const protocolVersion = 1

var closeCodeMeaning = map[int]string{
	4401: "unauthorized",
	4403: "forbidden",
	4409: "accountChanged",
	4410: "serviceStopped",
	4426: "protocolMismatch",
}

type reqResult struct {
	res       map[string]any
	delivered bool
}

type Client struct {
	ws        *wsConn
	token     string
	seq       int
	mu        sync.Mutex
	pending   map[string]chan map[string]any
	handlers  map[string][]func(any)
	cache     map[string]any
	welcome   map[string]any
	welcomeCh chan map[string]any
	done      chan struct{}
	closeErr  error
	Debug     bool
}

func NewClient(ws *wsConn, token string) *Client {
	return &Client{
		ws:        ws,
		token:     token,
		pending:   map[string]chan map[string]any{},
		handlers:  map[string][]func(any){},
		cache:     map[string]any{},
		welcomeCh: make(chan map[string]any, 1),
		done:      make(chan struct{}),
	}
}

// Connect performs the hello/welcome handshake.
func (c *Client) Connect(timeout time.Duration) error {
	hello := map[string]any{"t": "hello", "protocol": protocolVersion, "token": c.token}
	if err := c.sendJSON(hello); err != nil {
		return fmt.Errorf("send hello: %w", err)
	}
	go c.readLoop()
	select {
	case w := <-c.welcomeCh:
		c.welcome = w
		return nil
	case <-time.After(timeout):
		return errors.New("timeout waiting for welcome frame")
	case <-c.done:
		if c.closeErr != nil {
			return c.closeErr
		}
		return errors.New("connection closed before welcome")
	}
}

func (c *Client) sendJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if c.Debug {
		log.Printf("[send] %s", b)
	}
	return c.ws.WriteText(b)
}

func (c *Client) readLoop() {
	for {
		data, err := c.ws.ReadText()
		if err != nil {
			c.closeErr = err
			if ce, ok := err.(*CloseError); ok {
				if m, has := closeCodeMeaning[ce.Code]; has {
					c.closeErr = fmt.Errorf("%w (%s)", err, m)
				}
			}
			close(c.done)
			c.failAllPending()
			return
		}
		if c.Debug {
			log.Printf("[recv] %s", truncate(data, 4000))
		}
		var raw map[string]any
		if jsonErr := json.Unmarshal(data, &raw); jsonErr != nil || raw == nil {
			continue
		}
		decoded := Decode(raw).(map[string]any)
		t, _ := decoded["t"].(string)
		switch t {
		case "welcome":
			c.applyCache(decoded["cache"])
			select {
			case c.welcomeCh <- decoded:
			default:
			}
		case "res":
			id, _ := decoded["id"].(string)
			c.mu.Lock()
			ch := c.pending[id]
			if ch != nil {
				delete(c.pending, id)
			}
			c.mu.Unlock()
			if ch != nil {
				ch <- decoded
				close(ch)
			}
		case "cache":
			key, _ := decoded["key"].(string)
			c.mu.Lock()
			c.cache[key] = decoded["value"]
			c.mu.Unlock()
		case "evt":
			name, _ := decoded["event"].(string)
			c.mu.Lock()
			hs := append([]func(any){}, c.handlers[name]...)
			c.mu.Unlock()
			for _, h := range hs {
				safeCall(h, decoded["data"], name)
			}
		case "host":
			// host recovering/ready; overlay state is UI-only for us
		}
	}
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "...(truncated)"
}

func safeCall(h func(any), v any, name string) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[AgentsWeb] handler for '%s' failed: %v", name, r)
		}
	}()
	h(v)
}

func (c *Client) applyCache(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	c.mu.Lock()
	for k, val := range m {
		c.cache[k] = val
	}
	c.mu.Unlock()
}

func (c *Client) failAllPending() {
	c.mu.Lock()
	c.pending = map[string]chan map[string]any{}
	c.mu.Unlock()
	// pending Request calls wake up via the done channel instead.
}

// Request performs a req/res RPC round-trip.
func (c *Client) Request(method string, args []any, timeout time.Duration) (any, error) {
	c.mu.Lock()
	c.seq++
	id := fmt.Sprintf("r%d", c.seq)
	ch := make(chan map[string]any, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	frame := map[string]any{"t": "req", "id": id, "method": method, "args": args}
	if err := c.sendJSON(frame); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res, ok := <-ch:
		if !ok || res == nil {
			return nil, errors.New("connection lost during request " + method)
		}
		if okFlag, _ := res["ok"].(bool); okFlag {
			return res["result"], nil
		}
		errObj, _ := res["error"].(map[string]any)
		code, _ := errObj["code"].(string)
		msg, _ := errObj["message"].(string)
		if msg == "" {
			msg = JSONString(errObj)
		}
		return nil, fmt.Errorf("rpc %s failed [%s]: %s", method, code, msg)
	case <-timer.C:
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, fmt.Errorf("request %s timed out after %s", method, timeout)
	case <-c.done:
		return nil, fmt.Errorf("connection closed during request %s: %v", method, c.closeErr)
	}
}

// On registers an event handler.
func (c *Client) On(event string, fn func(any)) {
	c.mu.Lock()
	c.handlers[event] = append(c.handlers[event], fn)
	c.mu.Unlock()
}

// Subscribe sends {t:"on",event} to the server.
func (c *Client) Subscribe(event string) error {
	return c.sendJSON(map[string]any{"t": "on", "event": event})
}

// CacheGet reads the latest cached value for a key.
func (c *Client) CacheGet(key string) any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cache[key]
}

// MethodNames returns window-level RPC method names from welcome.
func (c *Client) MethodNames() []string {
	return namesOf(c.welcome["methods"])
}

// ConversationMethodNames returns conversation-level method names.
func (c *Client) ConversationMethodNames() []string {
	if arr, ok := c.welcome["conversationMethods"].([]any); ok {
		out := make([]string, 0, len(arr))
		for _, v := range arr {
			if s, ok := v.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return namesOf(c.welcome["conversationMethods"])
}

func namesOf(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		switch t := item.(type) {
		case string:
			out = append(out, t)
		case map[string]any:
			if s, ok := t["name"].(string); ok {
				out = append(out, s)
			}
		}
	}
	return out
}

func (c *Client) HasMethod(name string) bool {
	for _, m := range c.MethodNames() {
		if m == name {
			return true
		}
	}
	return false
}

func (c *Client) Close() { c.ws.Close() }
